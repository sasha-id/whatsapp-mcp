package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

var (
	albumPN      = types.NewJID("15551234567", types.DefaultUserServer)
	albumLID     = types.NewJID("99887766554433", types.HiddenUserServer)
	albumSelf    = types.NewJID("15550001111", types.DefaultUserServer)
	albumSelfLID = types.NewJID("11223344556677", types.HiddenUserServer)
	albumGroup   = types.NewJID("120363012345678901", types.GroupServer)
)

// fakeAlbumSender records uploads and sends instead of reaching WhatsApp. The
// first send is the album header. Numbers that pick a call are 1-based.
type fakeAlbumSender struct {
	mu       sync.Mutex
	uploads  []whatsmeow.UploadResponse
	types    []whatsmeow.MediaType
	sent     []*waProto.Message
	ids      []string
	to       []types.JID
	chat     types.JID // returned as SendResponse.Chat; empty: the recipient
	onUpload func()
	onSend   func()

	failUpload, failSend int
	uploadErr            error
	// A call that hangs ignores its context, as one queued in whatsmeow does.
	hangUpload, hangSend int
	release              chan struct{}
	free                 func() // lets a hanging call go on
}

func (f *fakeAlbumSender) IsConnected() bool { return true }

func (f *fakeAlbumSender) Upload(_ context.Context, data []byte, mediaType whatsmeow.MediaType) (whatsmeow.UploadResponse, error) {
	name := string(data)
	resp := whatsmeow.UploadResponse{
		URL: "https://mmg.whatsapp.net/v/" + name, DirectPath: "/v/" + name, MediaKey: []byte("key " + name),
		FileSHA256: []byte("sha " + name), FileEncSHA256: []byte("enc " + name), FileLength: uint64(len(data)),
	}
	f.mu.Lock()
	f.uploads = append(f.uploads, resp)
	f.types = append(f.types, mediaType)
	n := len(f.uploads)
	f.mu.Unlock()
	if f.onUpload != nil {
		f.onUpload()
	}
	if n == f.hangUpload {
		<-f.release
	}
	if n == f.failUpload {
		return whatsmeow.UploadResponse{}, f.uploadErr
	}
	return resp, nil
}

func (f *fakeAlbumSender) SendMessage(_ context.Context, to types.JID, msg *waProto.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	var id string
	if len(extra) > 0 {
		id = extra[0].ID
	}
	f.mu.Lock()
	f.sent = append(f.sent, msg)
	f.ids = append(f.ids, id)
	f.to = append(f.to, to)
	n := len(f.sent)
	f.mu.Unlock()
	if f.onSend != nil {
		f.onSend()
	}
	if n == f.hangSend {
		<-f.release
	}
	if n == f.failSend {
		return whatsmeow.SendResponse{ID: id}, errors.New("no answer")
	}
	chat := f.chat
	if chat.IsEmpty() {
		chat = to
	}
	return whatsmeow.SendResponse{ID: id, Chat: chat, Timestamp: time.Now()}, nil
}

func (f *fakeAlbumSender) counts() (uploads, sends int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.uploads), len(f.sent)
}

// albumFixture returns a handler sending through the fake, its store, and one
// file per name inside the only allowed media root. A file's content is its name.
func albumFixture(t *testing.T, fake *fakeAlbumSender, names ...string) (http.HandlerFunc, *MessageStore, []string) {
	t.Helper()
	fake.release = make(chan struct{})
	fake.free = sync.OnceFunc(func() { close(fake.release) })
	t.Cleanup(fake.free)
	root, err := canonicalizePath(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	paths := make([]string, len(names))
	for i, name := range names {
		paths[i] = writeFile(t, root, name, name)
	}
	client := newTestClientWithSelf(&mockLIDStore{
		lidByPN: map[types.JID]types.JID{albumPN: albumLID, albumSelf: albumSelfLID},
		pnByLID: map[types.JID]types.JID{albumLID: albumPN, albumSelfLID: albumSelf},
	}, albumSelf)
	ms := newTestMessageStore(t)
	return albumHandler(client, fake, ms, []string{root}), ms, paths
}

func postAlbum(t *testing.T, h http.Handler, recipient string, paths []string, caption string) (int, SendAlbumResponse) {
	t.Helper()
	body, err := json.Marshal(map[string]any{"recipient": recipient, "media_paths": paths, "caption": caption})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/album", bytes.NewReader(body)))
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("no answer")
	}
	var out SendAlbumResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("status %d, body %q: %v", rec.Code, rec.Body, err)
	}
	return rec.Code, out
}

func setAlbumBudgets(t *testing.T, upload, total time.Duration) {
	oldUpload, oldTotal := albumUploadBudget, albumTotalBudget
	albumUploadBudget, albumTotalBudget = upload, total
	t.Cleanup(func() { albumUploadBudget, albumTotalBudget = oldUpload, oldTotal })
}

func TestAlbum_SendsOneHeaderThenEveryItemLinkedToIt(t *testing.T) {
	fake := &fakeAlbumSender{}
	h, ms, paths := albumFixture(t, fake, "1.jpg", "22.png", "333.mp4", "4444.JPEG", "55555.webp", "666666.mov")
	mimeTypes := []string{"image/jpeg", "image/png", "video/mp4", "image/jpeg", "image/webp", "video/quicktime"}

	status, out := postAlbum(t, h, albumPN.User, paths, "trip")

	if status != http.StatusOK || !out.Success || len(out.Sent) != 6 || len(fake.sent) != 7 {
		t.Fatalf("status %d, %d messages, answer %+v", status, len(fake.sent), out)
	}
	header := fake.sent[0].GetAlbumMessage()
	if header.GetExpectedImageCount() != 4 || header.GetExpectedVideoCount() != 2 {
		t.Errorf("header = %v, want 4 images and 2 videos", header)
	}
	for i, msg := range fake.sent[1:] {
		link := msg.GetMessageContextInfo().GetMessageAssociation()
		if link.GetAssociationType() != waE2E.MessageAssociation_MEDIA_ALBUM || fake.ids[0] == "" || link.GetParentMessageKey().GetID() != fake.ids[0] {
			t.Errorf("item %d link = %v, want parent %q", i+1, link, fake.ids[0])
		}

		var media interface {
			GetURL() string
			GetDirectPath() string
			GetMimetype() string
			GetMediaKey() []byte
			GetFileSHA256() []byte
			GetFileEncSHA256() []byte
			GetFileLength() uint64
			GetCaption() string
		} = msg.GetImageMessage()
		wantType := whatsmeow.MediaImage
		if i == 2 || i == 5 {
			media, wantType = msg.GetVideoMessage(), whatsmeow.MediaVideo
		}
		got := whatsmeow.UploadResponse{
			URL: media.GetURL(), DirectPath: media.GetDirectPath(), MediaKey: media.GetMediaKey(),
			FileSHA256: media.GetFileSHA256(), FileEncSHA256: media.GetFileEncSHA256(), FileLength: media.GetFileLength(),
		}
		if !reflect.DeepEqual(got, fake.uploads[i]) || media.GetMimetype() != mimeTypes[i] || fake.types[i] != wantType {
			t.Errorf("item %d carries %+v (%s), want its own upload %+v", i+1, got, media.GetMimetype(), fake.uploads[i])
		}
		wantCaption := ""
		if i == 0 {
			wantCaption = "trip"
		}
		if media.GetCaption() != wantCaption {
			t.Errorf("item %d caption = %q, want %q", i+1, media.GetCaption(), wantCaption)
		}
		if want := (AlbumItem{MediaPath: paths[i], ID: fake.ids[i+1]}); out.Sent[i] != want {
			t.Errorf("sent[%d] = %+v, want %+v", i, out.Sent[i], want)
		}
	}

	// Stored as /api/send stores them: under the phone JID, redownloadable, and
	// no row for the header, which has nothing to show.
	rows, err := ms.GetMessages(albumPN.String(), 10)
	if err != nil || len(rows) != 6 {
		t.Fatalf("stored %d rows (%v), want 6", len(rows), err)
	}
	captions := 0
	for _, row := range rows {
		if row.Content == "trip" {
			captions++
		}
		if row.MediaType == "" || row.Filename == "" || !row.IsFromMe {
			t.Errorf("incomplete row %+v", row)
		}
	}
	if captions != 1 {
		t.Errorf("%d rows carry the caption, want 1", captions)
	}
	rowURL, key, sha, encSHA, length := queryMediaFields(t, ms, albumPN.String(), fake.ids[3])
	if rowURL != fake.uploads[2].URL || !hasCompleteMediaInfo(rowURL, key, sha, encSHA, length) {
		t.Errorf("item 3 cannot be downloaded again: url %q", rowURL)
	}
}

func TestAlbum_ParentKeyNamesTheChatItWentTo(t *testing.T) {
	returned := types.NewJID("11112222333344", types.HiddenUserServer)
	for name, c := range map[string]struct{ recipient, sentTo, returned, want types.JID }{
		"contact by phone number": {recipient: albumPN, sentTo: albumLID, want: albumLID},
		"chat WhatsApp returned":  {recipient: albumPN, sentTo: albumLID, returned: returned, want: returned},
		"group":                   {recipient: albumGroup, sentTo: albumGroup, want: albumGroup},
		"own chat":                {recipient: albumSelf, sentTo: albumSelfLID, want: albumSelfLID},
	} {
		t.Run(name, func(t *testing.T) {
			fake := &fakeAlbumSender{chat: c.returned}
			h, _, paths := albumFixture(t, fake, "1.jpg", "2.jpg")
			postAlbum(t, h, c.recipient.String(), paths, "")
			if len(fake.sent) != 3 {
				t.Fatalf("sent %d messages, want 3", len(fake.sent))
			}
			for i, msg := range fake.sent {
				if fake.to[i] != c.sentTo {
					t.Errorf("message %d went to %s, want %s", i, fake.to[i], c.sentTo)
				}
				if i == 0 {
					continue
				}
				key := msg.GetMessageContextInfo().GetMessageAssociation().GetParentMessageKey()
				if key.GetRemoteJID() != c.want.String() || !key.GetFromMe() || key.Participant != nil {
					t.Errorf("parent key = %v, want own message in %s without participant", key, c.want)
				}
			}
		})
	}
}

func TestAlbum_CarriesTheTimerSetDuringTheUploads(t *testing.T) {
	fake := &fakeAlbumSender{}
	h, ms, paths := albumFixture(t, fake, "1.jpg", "2.mp4")
	fake.onUpload = func() {
		if err := ms.UpdateChatEphemeralSettings(albumPN.String(), uint32(86400*len(fake.uploads)), int64(1700000000+len(fake.uploads))); err != nil {
			t.Error(err)
		}
	}

	postAlbum(t, h, albumLID.String(), paths, "")

	if len(fake.sent) != 3 {
		t.Fatalf("sent %d messages, want 3", len(fake.sent))
	}
	for i, ctx := range []*waProto.ContextInfo{
		fake.sent[0].GetAlbumMessage().GetContextInfo(),
		fake.sent[1].GetImageMessage().GetContextInfo(),
		fake.sent[2].GetVideoMessage().GetContextInfo(),
	} {
		if ctx.GetExpiration() != 2*86400 {
			t.Errorf("message %d expiration = %d, want the one set last", i, ctx.GetExpiration())
		}
	}
}

func TestAlbum_RefusesBeforeAnyUpload(t *testing.T) {
	fake := &fakeAlbumSender{}
	h, _, paths := albumFixture(t, fake, "1.jpg", "2.jpg", "a.pdf", "v.ogg", "big.mp4")
	if err := os.Truncate(paths[4], 64<<20+1); err != nil {
		t.Fatal(err)
	}
	outside := writeFile(t, t.TempDir(), "messages.jpg", "private")
	tooMany := make([]string, 31)
	for i := range tooMany {
		tooMany[i] = paths[0]
	}

	for name, c := range map[string]struct {
		recipient string
		paths     []string
		status    int
		says      string
	}{
		"no recipient":      {"", paths[:2], http.StatusBadRequest, "ecipient"},
		"no files":          {albumPN.User, nil, http.StatusBadRequest, "2 to 30"},
		"one file":          {albumPN.User, paths[:1], http.StatusBadRequest, "2 to 30"},
		"31 files":          {albumPN.User, tooMany, http.StatusBadRequest, "2 to 30"},
		"a PDF":             {albumPN.User, []string{paths[0], paths[2]}, http.StatusBadRequest, "a.pdf"},
		"a voice note":      {albumPN.User, []string{paths[0], paths[3]}, http.StatusBadRequest, "v.ogg"},
		"over 64 MB":        {albumPN.User, []string{paths[0], paths[4]}, http.StatusBadRequest, "send_file"},
		"outside the roots": {albumPN.User, []string{paths[0], outside}, http.StatusForbidden, "media_path rejected"},
	} {
		t.Run(name, func(t *testing.T) {
			status, out := postAlbum(t, h, c.recipient, c.paths, "")
			if status != c.status || out.Success || !strings.Contains(out.Message, "Nothing was sent") || !strings.Contains(out.Message, c.says) {
				t.Errorf("status %d, answer %+v", status, out)
			}
			if uploads, sends := fake.counts(); uploads != 0 || sends != 0 {
				t.Errorf("%d uploads and %d sends for a refused album", uploads, sends)
			}
		})
	}
}

func TestAlbum_FailedUploadSendsNothingAndHidesTheUploadURL(t *testing.T) {
	fake := &fakeAlbumSender{failUpload: 2, uploadErr: fmt.Errorf("failed to execute request: %w", &url.Error{
		Op: "Post", URL: "https://mmg.whatsapp.net/mms/image/abc?auth=SECRET&token=abc", Err: errors.New("connection reset"),
	})}
	h, _, paths := albumFixture(t, fake, "1.jpg", "2.jpg", "3.jpg")

	stdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	status, out := postAlbum(t, h, albumPN.User, paths, "")
	os.Stdout = stdout
	_ = w.Close()
	log, _ := io.ReadAll(r)

	if status != http.StatusInternalServerError || out.Success ||
		!strings.Contains(out.Message, "Nothing was sent") || !strings.Contains(out.Message, "connection reset") {
		t.Errorf("status %d, answer %+v", status, out)
	}
	for where, text := range map[string]string{"answer": out.Message, "log": string(log)} {
		if strings.Contains(text, "SECRET") || strings.Contains(text, "auth=") || strings.Contains(text, "token=") {
			t.Errorf("the %s carries the upload URL: %s", where, text)
		}
	}
	if len(fake.uploads) != 2 || len(fake.sent) != 0 {
		t.Errorf("%d uploads and %d sends, want 2 and 0", len(fake.uploads), len(fake.sent))
	}
	if len(out.Sent) != 0 || out.Unconfirmed != nil || !reflect.DeepEqual(out.NotSent, paths) {
		t.Errorf("answer %+v, want every file as not sent", out)
	}
}

func TestAlbum_AFailedSendStopsAndMayHaveArrived(t *testing.T) {
	for name, c := range map[string]struct {
		failSend int
		says     string
	}{
		"header":     {1, "empty album header may have arrived"},
		"first item": {2, "0 of 5"},
		"third item": {4, "2 of 5"},
		"last item":  {6, "4 of 5"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := &fakeAlbumSender{failSend: c.failSend}
			h, ms, paths := albumFixture(t, fake, "1.jpg", "2.jpg", "3.jpg", "4.jpg", "5.mp4")

			status, out := postAlbum(t, h, albumPN.User, paths, "")

			if status != http.StatusInternalServerError || out.Success || strings.Contains(out.Message, "Nothing was sent") ||
				!strings.Contains(out.Message, c.says) || !strings.Contains(out.Message, "Check the chat") {
				t.Errorf("status %d, answer %+v", status, out)
			}
			if len(fake.sent) != c.failSend {
				t.Fatalf("%d sends, want %d: no retry and nothing after the failure", len(fake.sent), c.failSend)
			}
			sent := []AlbumItem{}
			for i := 1; i < c.failSend-1; i++ {
				sent = append(sent, AlbumItem{MediaPath: paths[i-1], ID: fake.ids[i]})
			}
			unconfirmed, notSent := AlbumItem{ID: fake.ids[c.failSend-1]}, paths
			if c.failSend > 1 {
				unconfirmed.MediaPath, notSent = paths[c.failSend-2], paths[c.failSend-1:]
			}
			if !reflect.DeepEqual(out.Sent, sent) || unconfirmed.ID == "" || out.Unconfirmed == nil || *out.Unconfirmed != unconfirmed {
				t.Errorf("sent = %+v, unconfirmed = %+v; want %+v and %+v", out.Sent, out.Unconfirmed, sent, unconfirmed)
			}
			if len(out.NotSent) != len(notSent) || (len(notSent) > 0 && !reflect.DeepEqual(out.NotSent, notSent)) {
				t.Errorf("not_sent = %q, want %q", out.NotSent, notSent)
			}
			if rows, err := ms.GetMessages(albumPN.String(), 10); err != nil || len(rows) != len(sent) {
				t.Errorf("stored %d rows (%v), want the %d that went out", len(rows), err, len(sent))
			}
		})
	}
}

func TestAlbum_HangingUploadIsGivenUpAndNothingIsSent(t *testing.T) {
	setAlbumBudgets(t, 50*time.Millisecond, time.Minute)
	fake := &fakeAlbumSender{hangUpload: 2}
	h, _, paths := albumFixture(t, fake, "1.jpg", "2.jpg", "3.jpg")

	_, out := postAlbum(t, h, albumPN.User, paths, "")

	if out.Success || !strings.Contains(out.Message, "Nothing was sent") || !strings.Contains(out.Message, "fewer or smaller files") {
		t.Errorf("answer %+v", out)
	}
	if _, sends := fake.counts(); sends != 0 {
		t.Errorf("%d sends after the uploads ran out of time", sends)
	}
	fake.free()
	time.Sleep(50 * time.Millisecond)
	if uploads, _ := fake.counts(); uploads != 2 {
		t.Errorf("%d uploads started, want none after the answer", uploads)
	}
}

func TestAlbum_HangingSendIsGivenUpAndReported(t *testing.T) {
	setAlbumBudgets(t, 100*time.Millisecond, 150*time.Millisecond)
	fake := &fakeAlbumSender{hangSend: 3}
	h, _, paths := albumFixture(t, fake, "1.jpg", "2.jpg", "3.jpg")

	_, out := postAlbum(t, h, albumPN.User, paths, "")

	if out.Success || len(out.Sent) != 1 || out.Unconfirmed == nil || out.Unconfirmed.MediaPath != paths[1] || out.Unconfirmed.ID == "" ||
		!reflect.DeepEqual(out.NotSent, paths[2:]) {
		t.Errorf("answer %+v, unconfirmed %+v", out, out.Unconfirmed)
	}
	if _, sends := fake.counts(); sends != 3 {
		t.Errorf("%d sends, want 3", sends)
	}
}

// The store is held past the deadline, so time runs out while nothing is being sent.
func TestAlbum_OutOfTimeBetweenSendsLeavesTheRestNotSent(t *testing.T) {
	for name, sends := range map[string]int{"before the header": 0, "before the second item": 2} {
		t.Run(name, func(t *testing.T) {
			setAlbumBudgets(t, 100*time.Millisecond, 100*time.Millisecond)
			fake := &fakeAlbumSender{}
			h, ms, paths := albumFixture(t, fake, "1.jpg", "2.jpg", "3.jpg")
			ms.db.SetMaxOpenConns(1)
			holdStore := func() {
				conn, err := ms.db.Conn(context.Background())
				if err != nil {
					t.Error(err)
					return
				}
				time.AfterFunc(200*time.Millisecond, func() { _ = conn.Close() })
			}
			fake.onUpload = func() {
				if sends == 0 && len(fake.uploads) == len(paths) {
					holdStore()
				}
			}
			fake.onSend = func() {
				if sends > 0 && len(fake.sent) == sends {
					holdStore()
				}
			}

			_, out := postAlbum(t, h, albumPN.User, paths, "")

			sentFiles := max(sends-1, 0)
			if out.Success || out.Unconfirmed != nil || len(out.Sent) != sentFiles || !reflect.DeepEqual(out.NotSent, paths[sentFiles:]) {
				t.Errorf("answer %+v, unconfirmed %+v", out, out.Unconfirmed)
			}
			if strings.Contains(out.Message, "Nothing was sent") != (sends == 0) {
				t.Errorf("message = %q", out.Message)
			}
			if _, n := fake.counts(); n != sends {
				t.Errorf("%d sends, want %d", n, sends)
			}
		})
	}
}

func TestAlbumRoute_NeedsTheTokenAndTheMediaRoots(t *testing.T) {
	const token = "supersecrettoken1234567890abcdef"
	root := t.TempDir()
	mux := newRESTMux(newTestClient(&mockLIDStore{}), newTestMessageStore(t), 8080, token, []string{root})
	outside := writeFile(t, t.TempDir(), "messages.jpg", "private")
	for auth, want := range map[string]int{"": http.StatusUnauthorized, "Bearer " + token: http.StatusForbidden} {
		body := fmt.Sprintf(`{"recipient":"15551234567","media_paths":[%q,%q]}`, outside, outside)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/api/album", strings.NewReader(body))
		req.Header.Set("Authorization", auth)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Errorf("authorization %q: status %d, want %d", auth, rec.Code, want)
		}
	}
}
