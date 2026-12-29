package main

// Albums: several photos and videos WhatsApp groups under one header message.
//
// whatsmeow has no call for it. The header (AlbumMessage) announces how many
// photos and videos follow; each one is a message of its own whose
// MessageAssociation names the header as its parent.
//
// Adapted from https://github.com/BadPirate/whatsapp-mcp/pull/30 (photos only),
// MIT License, Copyright (c) 2025 Luke Harries; the full text is in LICENSE.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

const (
	minAlbumItems = 2
	maxAlbumItems = 30
	// WhatsApp's own video limit on a slow connection. A file and its encrypted
	// copy are in memory together, so this also keeps a small container alive.
	maxAlbumFileBytes = 64 << 20
)

// Counted from the start of the request. The answer has to beat the server's
// 60 s WriteTimeout, the MCP server's own timeout (ALBUM_TIMEOUT_S) and the 60 s
// after which MCP clients commonly give up. Variables for the tests.
var (
	albumUploadBudget = 35 * time.Second
	albumTotalBudget  = 52 * time.Second
)

// mediaSender is the part of whatsmeow.Client that sends media.
type mediaSender interface {
	IsConnected() bool
	Upload(ctx context.Context, plaintext []byte, mediaType whatsmeow.MediaType) (whatsmeow.UploadResponse, error)
	SendMessage(ctx context.Context, to types.JID, message *waProto.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error)
}

// SendAlbumRequest is the request body for the /api/album endpoint.
type SendAlbumRequest struct {
	Recipient  string   `json:"recipient"`
	MediaPaths []string `json:"media_paths"`
	Caption    string   `json:"caption,omitempty"`
}

// AlbumItem is one message of the album. The album header has no MediaPath.
type AlbumItem struct {
	MediaPath string `json:"media_path,omitempty"`
	ID        string `json:"id"`
}

// SendAlbumResponse says what became of each file. Unconfirmed is the message
// WhatsApp did not confirm, so it may have arrived; NotSent were never sent.
type SendAlbumResponse struct {
	Success     bool        `json:"success"`
	Message     string      `json:"message"`
	Sent        []AlbumItem `json:"sent"`
	Unconfirmed *AlbumItem  `json:"unconfirmed,omitempty"`
	NotSent     []string    `json:"not_sent,omitempty"`
}

func nothingSent(paths []string, err error) SendAlbumResponse {
	return SendAlbumResponse{Message: fmt.Sprintf("Nothing was sent. %v", err), Sent: []AlbumItem{}, NotSent: paths}
}

// within returns when f does or when ctx ends, whichever is first: whatsmeow
// does not watch the context while a call waits for its locks.
func within[T any](ctx context.Context, f func() (T, error)) (T, error) {
	type result struct {
		value T
		err   error
	}
	done := make(chan result, 1)
	go func() {
		value, err := f()
		done <- result{value, err}
	}()
	select {
	case r := <-done:
		return r.value, r.err
	case <-ctx.Done():
		var none T
		return none, ctx.Err()
	}
}

// albumPaths checks every file before any is read, and returns their canonical
// paths, or the HTTP status to refuse the request with.
func albumPaths(mediaPaths, allowedMediaRoots []string) ([]string, int, error) {
	if n := len(mediaPaths); n < minAlbumItems || n > maxAlbumItems {
		return nil, http.StatusBadRequest, fmt.Errorf("An album takes %d to %d photos and videos, got %d", minAlbumItems, maxAlbumItems, n)
	}
	paths := make([]string, len(mediaPaths))
	for i, mediaPath := range mediaPaths {
		canonical, err := validateMediaPath(mediaPath, allowedMediaRoots)
		if err != nil {
			return nil, http.StatusForbidden, fmt.Errorf("media_path rejected: %v", err)
		}
		if mediaType, _, _ := classifyMediaPath(canonical); mediaType != whatsmeow.MediaImage && mediaType != whatsmeow.MediaVideo {
			return nil, http.StatusBadRequest, fmt.Errorf("%s is not a photo or video", filepath.Base(canonical))
		}
		if info, err := os.Stat(canonical); err == nil && info.Size() > maxAlbumFileBytes {
			return nil, http.StatusBadRequest, fmt.Errorf("%s is over %d MB; send it on its own with send_file", filepath.Base(canonical), maxAlbumFileBytes>>20)
		}
		paths[i] = canonical
	}
	return paths, http.StatusOK, nil
}

// uploadedAlbum is the header and then the items, ready to send, with the
// items' uploads.
type uploadedAlbum struct {
	recipient types.JID
	messages  []*waProto.Message
	uploads   []whatsmeow.UploadResponse
}

func uploadAlbum(ctx context.Context, client *whatsmeow.Client, sender mediaSender, recipient string, paths []string, caption string) (*uploadedAlbum, error) {
	recipientJID, err := resolveRecipientJID(client, recipient)
	if err != nil {
		return nil, err
	}
	var images, videos uint32
	header := &waE2E.AlbumMessage{ExpectedImageCount: &images, ExpectedVideoCount: &videos}
	album := &uploadedAlbum{recipient: recipientJID, messages: []*waProto.Message{{AlbumMessage: header}}}
	for _, path := range paths {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("Error reading media file: %v", err)
		}
		mediaType, mimeType, _ := classifyMediaPath(path)
		upload, err := uploadMedia(ctx, sender, data, mediaType)
		if err != nil {
			return nil, fmt.Errorf("Error uploading %s: %v", filepath.Base(path), err)
		}
		if mediaType == whatsmeow.MediaVideo {
			videos++
		} else {
			images++
		}
		album.uploads = append(album.uploads, upload)
		album.messages = append(album.messages, newPhotoOrVideoMessage(mediaType, mimeType, caption, upload))
		caption = "" // only the first item carries it
	}
	return album, nil
}

// sendAlbum uploads every file first, so a failed upload sends nothing, then
// sends the header and the items in order. It stops at the first failure.
func sendAlbum(start time.Time, client *whatsmeow.Client, sender mediaSender, messageStore *MessageStore, recipient string, paths []string, caption string) SendAlbumResponse {
	// Not the request's context: a caller that hangs up must not cut the album in half.
	ctx, cancel := context.WithDeadline(context.Background(), start.Add(albumTotalBudget))
	defer cancel()
	uploadCtx, cancelUploads := context.WithDeadline(ctx, start.Add(albumUploadBudget))
	defer cancelUploads()

	if !sender.IsConnected() {
		return nothingSent(paths, errors.New("Not connected to WhatsApp"))
	}
	storageJID, err := parseRecipientJID(recipient)
	if err != nil {
		return nothingSent(paths, err)
	}
	album, err := within(uploadCtx, func() (*uploadedAlbum, error) {
		return uploadAlbum(uploadCtx, client, sender, recipient, paths, caption)
	})
	if uploadCtx.Err() != nil {
		err = fmt.Errorf("The uploads took longer than %v; try fewer or smaller files", albumUploadBudget)
	}
	if err != nil {
		return nothingSent(paths, err)
	}
	// Read after the uploads: the timer can change while they run.
	settings, err := messageStore.GetChatEphemeralSettings(resolveUserJID(client, storageJID, types.EmptyJID).String())
	if err != nil && err != sql.ErrNoRows {
		return nothingSent(paths, fmt.Errorf("Error loading chat settings: %v", err))
	}

	out := SendAlbumResponse{Sent: []AlbumItem{}}
	var header whatsmeow.SendResponse
	for i, msg := range album.messages {
		if ctx.Err() != nil {
			if i == 0 {
				return nothingSent(paths, errors.New("The time ran out; try fewer or smaller files"))
			}
			out.NotSent = paths[i-1:]
			out.Message = fmt.Sprintf("%d of %d photos and videos were sent before the time ran out. Check the chat before sending again.", len(out.Sent), len(paths))
			return out
		}
		// The ID is chosen here, so it is known even without an answer.
		item, name := AlbumItem{ID: client.GenerateMessageID()}, "an empty album header"
		if i > 0 {
			item.MediaPath, name = paths[i-1], filepath.Base(paths[i-1])
			msg.MessageContextInfo = &waProto.MessageContextInfo{MessageAssociation: &waE2E.MessageAssociation{
				AssociationType: waE2E.MessageAssociation_MEDIA_ALBUM.Enum(),
				// The chat the header really went to, which can differ from the
				// recipient (LID or phone number).
				ParentMessageKey: client.BuildMessageKey(header.Chat, types.EmptyJID, header.ID),
			}}
		}
		applyChatEphemeralSettings(msg, settings)
		resp, err := within(ctx, func() (whatsmeow.SendResponse, error) {
			return sender.SendMessage(ctx, album.recipient, msg, whatsmeow.SendRequestExtra{ID: item.ID})
		})
		if err != nil {
			out.Unconfirmed, out.NotSent = &item, paths[i:]
			out.Message = fmt.Sprintf("%d of %d photos and videos were sent. In addition, %s may have arrived: %v. Check the chat before sending again.",
				len(out.Sent), len(paths), name, err)
			return out
		}
		if i == 0 {
			// No row in the store: the header has neither text nor media, so
			// list_messages would show an empty message. Received albums have none either.
			header = resp
			continue
		}
		storeOutboundMessage(client, messageStore, storageJID, resp, extractTextContent(msg), paths[i-1], album.uploads[i-1], "")
		out.Sent = append(out.Sent, item)
	}
	out.Success = true
	out.Message = fmt.Sprintf("Album of %d sent to %s", len(paths), recipient)
	return out
}

// albumHandler serves POST /api/album. sender is client, or a fake in tests.
func albumHandler(client *whatsmeow.Client, sender mediaSender, messageStore *MessageStore, allowedMediaRoots []string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req SendAlbumRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		fmt.Printf("→ /api/album recipient=%q files=%d caption_len=%d\n", req.Recipient, len(req.MediaPaths), len(req.Caption))

		var out SendAlbumResponse
		paths, status, err := albumPaths(req.MediaPaths, allowedMediaRoots)
		if req.Recipient == "" {
			status, err = http.StatusBadRequest, errors.New("Recipient is required")
		}
		if err != nil {
			out = nothingSent(req.MediaPaths, err)
		} else if out = sendAlbum(start, client, sender, messageStore, req.Recipient, paths, req.Caption); !out.Success {
			status = http.StatusInternalServerError
		}
		fmt.Printf("← /api/album success=%v status=%q\n", out.Success, out.Message)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(out)
	}
}
