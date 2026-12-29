package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

var (
	albumPN   = types.NewJID("15551234567", types.DefaultUserServer)
	albumLID  = types.NewJID("99887766554433", types.HiddenUserServer)
	albumSelf = types.NewJID("15550001111", types.DefaultUserServer)
)

// fakeAlbumSender records uploads and sends instead of reaching WhatsApp. IDs
// are handed out in send order: M0 is the album itself, M1 its first item.
type fakeAlbumSender struct {
	uploads      []whatsmeow.MediaType
	sent         []*waProto.Message
	to           []types.JID
	chat         types.JID // returned as SendResponse.Chat; empty: the recipient
	failUpload   int       // 1-based upload that fails
	failSend     int       // 1-based send that fails
	delay        time.Duration
	unboundedCtx bool
}

func (f *fakeAlbumSender) IsConnected() bool { return true }

func (f *fakeAlbumSender) Upload(ctx context.Context, data []byte, mediaType whatsmeow.MediaType) (whatsmeow.UploadResponse, error) {
	f.checkDeadline(ctx)
	f.uploads = append(f.uploads, mediaType)
	if len(f.uploads) == f.failUpload {
		return whatsmeow.UploadResponse{}, errors.New("upload refused")
	}
	path := "/v/" + string(data)
	return whatsmeow.UploadResponse{
		URL: "https://mmg.whatsapp.net" + path, DirectPath: path, MediaKey: []byte{1},
		FileSHA256: []byte{2}, FileEncSHA256: []byte{3}, FileLength: uint64(len(data)),
	}, nil
}

func (f *fakeAlbumSender) SendMessage(ctx context.Context, to types.JID, msg *waProto.Message, _ ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	f.checkDeadline(ctx)
	time.Sleep(f.delay)
	id := fmt.Sprintf("M%d", len(f.sent))
	f.sent = append(f.sent, msg)
	f.to = append(f.to, to)
	if len(f.sent) == f.failSend {
		return whatsmeow.SendResponse{ID: id}, errors.New("no answer")
	}
	chat := f.chat
	if chat.IsEmpty() {
		chat = to
	}
	return whatsmeow.SendResponse{ID: id, Chat: chat, Timestamp: time.Now()}, nil
}

func (f *fakeAlbumSender) checkDeadline(ctx context.Context) {
	if _, ok := ctx.Deadline(); !ok {
		f.unboundedCtx = true
	}
}

// albumFixture returns a handler sending through the fake, its store, and one
// file per name inside the only allowed media root. A file's content is its name.
func albumFixture(t *testing.T, fake *fakeAlbumSender, names ...string) (http.HandlerFunc, *MessageStore, []string) {
	t.Helper()
	root, err := canonicalizePath(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	paths := make([]string, len(names))
	for i, name := range names {
		paths[i] = writeFile(t, root, name, name)
	}
	client := newTestClientWithSelf(&mockLIDStore{
		lidByPN: map[types.JID]types.JID{albumPN: albumLID},
		pnByLID: map[types.JID]types.JID{albumLID: albumPN},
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
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/album", strings.NewReader(string(body))))
	var out SendAlbumResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("status %d, body %q: %v", rec.Code, rec.Body, err)
	}
	return rec.Code, out
}

func TestAlbum_SendsOneParentThenEveryItemLinkedToIt(t *testing.T) {
	fake := &fakeAlbumSender{}
	h, ms, paths := albumFixture(t, fake, "1.jpg", "2.png", "3.mp4", "4.JPEG", "5.webp", "6.mov")

	status, out := postAlbum(t, h, albumPN.User, paths, "trip")

	if status != http.StatusOK || !out.Success {
		t.Fatalf("status %d, answer %+v", status, out)
	}
	if len(fake.sent) != 7 {
		t.Fatalf("sent %d messages, want the parent and 6 items", len(fake.sent))
	}
	parent := fake.sent[0].GetAlbumMessage()
	if parent.GetExpectedImageCount() != 4 || parent.GetExpectedVideoCount() != 2 {
		t.Errorf("parent = %v, want 4 images and 2 videos", parent)
	}
	for i, msg := range fake.sent[1:] {
		link := msg.GetMessageContextInfo().GetMessageAssociation()
		key := link.GetParentMessageKey()
		if link.GetAssociationType() != waE2E.MessageAssociation_MEDIA_ALBUM ||
			key.GetID() != "M0" || !key.GetFromMe() || key.GetRemoteJID() != albumLID.String() {
			t.Errorf("item %d link = %v", i+1, link)
		}
		video := i == 2 || i == 5
		if (msg.VideoMessage != nil) != video || (msg.ImageMessage != nil) == video {
			t.Errorf("item %d has the wrong media type: %v", i+1, msg)
		}
		want := ""
		if i == 0 {
			want = "trip"
		}
		if got := extractTextContent(msg); got != want {
			t.Errorf("item %d caption = %q, want %q", i+1, got, want)
		}
	}
	for i, to := range fake.to {
		if to != albumLID {
			t.Errorf("message %d went to %s, want the LID /api/send would use", i, to)
		}
	}
	if fake.unboundedCtx {
		t.Error("an upload or send ran without a deadline")
	}
	for i, item := range out.Sent {
		if want := (AlbumItem{MediaPath: paths[i], ID: fmt.Sprintf("M%d", i+1)}); item != want {
			t.Errorf("sent[%d] = %+v, want %+v", i, item, want)
		}
	}

	// Stored as /api/send stores them: under the phone JID, redownloadable, and
	// no row for the parent, which has nothing to show.
	rows, err := ms.GetMessages(albumPN.String(), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 6 || len(out.Sent) != 6 {
		t.Fatalf("stored %d rows and answered %d items, want 6 and 6", len(rows), len(out.Sent))
	}
	captions := 0
	for _, row := range rows {
		if row.Content == "trip" {
			captions++
		} else if row.Content != "" {
			t.Errorf("unexpected content %q", row.Content)
		}
		if row.MediaType == "" || row.Filename == "" || !row.IsFromMe {
			t.Errorf("incomplete row %+v", row)
		}
	}
	if captions != 1 {
		t.Errorf("%d rows carry the caption, want 1", captions)
	}
	url, key, sha, encSHA, length := queryMediaFields(t, ms, albumPN.String(), "M3")
	if url != "https://mmg.whatsapp.net/v/3.mp4" || !hasCompleteMediaInfo(url, key, sha, encSHA, length) {
		t.Errorf("item 3 cannot be downloaded again: url %q", url)
	}
}

func TestAlbum_ParentKeyUsesTheChatWhatsAppReturned(t *testing.T) {
	returned := types.NewJID("11112222333344", types.HiddenUserServer)
	fake := &fakeAlbumSender{chat: returned}
	h, _, paths := albumFixture(t, fake, "1.jpg", "2.jpg")

	postAlbum(t, h, albumPN.String(), paths, "")

	if len(fake.sent) != 3 {
		t.Fatalf("sent %d messages, want 3", len(fake.sent))
	}
	for _, msg := range fake.sent[1:] {
		if got := msg.GetMessageContextInfo().GetMessageAssociation().GetParentMessageKey().GetRemoteJID(); got != returned.String() {
			t.Errorf("parent key chat = %q, want %q", got, returned)
		}
	}
}

func TestAlbum_CarriesTheChatsDisappearingTimer(t *testing.T) {
	fake := &fakeAlbumSender{}
	h, ms, paths := albumFixture(t, fake, "1.jpg", "2.mp4")
	if err := ms.UpdateChatEphemeralSettings(albumPN.String(), 86400, 1700000000); err != nil {
		t.Fatal(err)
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
		if ctx.GetExpiration() != 86400 {
			t.Errorf("message %d expiration = %d, want 86400", i, ctx.GetExpiration())
		}
	}
}

func TestAlbum_RefusesBeforeAnyUpload(t *testing.T) {
	fake := &fakeAlbumSender{}
	h, _, paths := albumFixture(t, fake, "1.jpg", "2.jpg", "a.pdf", "v.ogg")
	outside := writeFile(t, t.TempDir(), "messages.jpg", "private")
	tooMany := make([]string, 101)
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
		"no files":          {albumPN.User, nil, http.StatusBadRequest, "2 to 100"},
		"one file":          {albumPN.User, paths[:1], http.StatusBadRequest, "2 to 100"},
		"101 files":         {albumPN.User, tooMany, http.StatusBadRequest, "2 to 100"},
		"a PDF":             {albumPN.User, []string{paths[0], paths[2]}, http.StatusBadRequest, "a.pdf"},
		"a voice note":      {albumPN.User, []string{paths[0], paths[3]}, http.StatusBadRequest, "v.ogg"},
		"outside the roots": {albumPN.User, []string{paths[0], outside}, http.StatusForbidden, "media_path rejected"},
	} {
		t.Run(name, func(t *testing.T) {
			status, out := postAlbum(t, h, c.recipient, c.paths, "")
			if status != c.status || out.Success || !strings.Contains(out.Message, c.says) {
				t.Errorf("status %d, answer %+v", status, out)
			}
			if len(fake.uploads) != 0 || len(fake.sent) != 0 {
				t.Errorf("%d uploads and %d sends for a refused album", len(fake.uploads), len(fake.sent))
			}
		})
	}
}

func TestAlbum_FailedUploadSendsNothing(t *testing.T) {
	fake := &fakeAlbumSender{failUpload: 2}
	h, _, paths := albumFixture(t, fake, "1.jpg", "2.jpg", "3.jpg")

	status, out := postAlbum(t, h, albumPN.User, paths, "")

	if status != http.StatusInternalServerError || out.Success || !strings.Contains(out.Message, "Nothing was sent") {
		t.Errorf("status %d, answer %+v", status, out)
	}
	if len(fake.uploads) != 2 || len(fake.sent) != 0 {
		t.Errorf("%d uploads and %d sends, want 2 and 0", len(fake.uploads), len(fake.sent))
	}
	if len(out.Sent) != 0 || !reflect.DeepEqual(out.NotSent, paths) {
		t.Errorf("answer %+v, want every file as not sent", out)
	}
}

func TestAlbum_FailureAtItemThreeStopsAndReportsWhatWentOut(t *testing.T) {
	fake := &fakeAlbumSender{failSend: 4} // the parent is the first send
	h, ms, paths := albumFixture(t, fake, "1.jpg", "2.jpg", "3.jpg", "4.jpg", "5.mp4")

	status, out := postAlbum(t, h, albumPN.User, paths, "")

	if status != http.StatusInternalServerError || out.Success || !strings.Contains(out.Message, "2 of 5") {
		t.Errorf("status %d, answer %+v", status, out)
	}
	if want := []AlbumItem{{paths[0], "M1"}, {paths[1], "M2"}}; !reflect.DeepEqual(out.Sent, want) {
		t.Errorf("sent = %+v, want %+v", out.Sent, want)
	}
	if out.Failed != paths[2] || !reflect.DeepEqual(out.NotSent, paths[3:]) {
		t.Errorf("failed = %q, not_sent = %q", out.Failed, out.NotSent)
	}
	if len(fake.sent) != 4 {
		t.Errorf("%d sends, want 4: no retry and nothing after the failure", len(fake.sent))
	}
	if rows, err := ms.GetMessages(albumPN.String(), 10); err != nil || len(rows) != 2 {
		t.Errorf("stored %d rows (%v), want the 2 that went out", len(rows), err)
	}
}

func TestAlbum_AnswersAfterTheServersWriteTimeout(t *testing.T) {
	fake := &fakeAlbumSender{delay: 60 * time.Millisecond}
	h, _, paths := albumFixture(t, fake, "1.jpg", "2.jpg")
	server := httptest.NewUnstartedServer(h)
	server.Config.WriteTimeout = 50 * time.Millisecond
	server.Start()
	defer server.Close()

	body, _ := json.Marshal(map[string]any{"recipient": albumPN.User, "media_paths": paths})
	resp, err := http.Post(server.URL, "application/json", strings.NewReader(string(body)))
	if err != nil {
		t.Fatalf("the answer was cut off after %d sends: %v", len(fake.sent), err)
	}
	defer func() { _ = resp.Body.Close() }()
	answer, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || len(fake.sent) != 3 {
		t.Errorf("status %d after %d sends: %s", resp.StatusCode, len(fake.sent), answer)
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
