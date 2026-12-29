package main

// Albums: several photos and videos WhatsApp groups under one parent message.
//
// whatsmeow has no call for it. The parent (AlbumMessage) announces how many
// photos and videos follow; each one is a message of its own whose
// MessageAssociation names the parent.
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
	"path/filepath"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

const (
	minAlbumItems = 2
	// What WhatsApp's own apps send at once: https://faq.whatsapp.com/453914586839706
	maxAlbumItems = 100

	// Uploads and sends fail once albumTimeout has passed. One queued behind
	// another send in whatsmeow notices late, hence the margin for the answer;
	// the MCP server waits longer than both together.
	albumTimeout      = 10 * time.Minute
	albumAnswerMargin = 2 * time.Minute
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

// AlbumItem is a photo or video that was sent, with its message ID.
type AlbumItem struct {
	MediaPath string `json:"media_path"`
	ID        string `json:"id"`
}

// SendAlbumResponse says what became of each file. Failed is the one whose send
// returned an error, so it may have arrived; NotSent were never sent.
type SendAlbumResponse struct {
	Success bool        `json:"success"`
	Message string      `json:"message"`
	Sent    []AlbumItem `json:"sent"`
	Failed  string      `json:"failed,omitempty"`
	NotSent []string    `json:"not_sent,omitempty"`
}

// albumPaths checks every file before any is read, and returns their canonical
// paths, or the HTTP status to refuse the request with.
func albumPaths(mediaPaths, allowedMediaRoots []string) ([]string, int, error) {
	if n := len(mediaPaths); n < minAlbumItems || n > maxAlbumItems {
		return nil, http.StatusBadRequest, fmt.Errorf("an album takes %d to %d photos and videos, got %d", minAlbumItems, maxAlbumItems, n)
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
		paths[i] = canonical
	}
	return paths, http.StatusOK, nil
}

// sendAlbum uploads every file first, so a failed upload sends nothing, then
// sends the parent and the items in order. It stops at the first failure.
func sendAlbum(ctx context.Context, client *whatsmeow.Client, sender mediaSender, messageStore *MessageStore, recipient string, paths []string, caption string) SendAlbumResponse {
	nothingSent := func(err error) SendAlbumResponse {
		return SendAlbumResponse{Message: fmt.Sprintf("Nothing was sent. %v", err), Sent: []AlbumItem{}, NotSent: paths}
	}
	if !sender.IsConnected() {
		return nothingSent(errors.New("Not connected to WhatsApp"))
	}
	storageJID, err := parseRecipientJID(recipient)
	if err != nil {
		return nothingSent(err)
	}
	recipientJID, err := resolveRecipientJID(client, recipient)
	if err != nil {
		return nothingSent(err)
	}
	settings, err := messageStore.GetChatEphemeralSettings(resolveUserJID(client, storageJID, types.EmptyJID).String())
	if err != nil && err != sql.ErrNoRows {
		return nothingSent(fmt.Errorf("Error loading chat settings: %v", err))
	}

	album := &waE2E.AlbumMessage{ExpectedImageCount: proto.Uint32(0), ExpectedVideoCount: proto.Uint32(0)}
	uploads := make([]whatsmeow.UploadResponse, len(paths))
	items := make([]*waProto.Message, len(paths))
	for i, path := range paths {
		_, upload, mediaType, mimeType, err := uploadMediaFile(ctx, sender, path)
		if err != nil {
			return nothingSent(fmt.Errorf("%s: %v", filepath.Base(path), err))
		}
		if mediaType == whatsmeow.MediaVideo {
			*album.ExpectedVideoCount++
		} else {
			*album.ExpectedImageCount++
		}
		itemCaption := ""
		if i == 0 {
			itemCaption = caption
		}
		uploads[i] = upload
		items[i] = newPhotoOrVideoMessage(mediaType, mimeType, itemCaption, upload)
		applyChatEphemeralSettings(items[i], settings)
	}

	// The parent gets no row in the store: it has neither text nor media, so
	// list_messages would show an empty message. Received albums have none either.
	parentMsg := &waProto.Message{AlbumMessage: album}
	applyChatEphemeralSettings(parentMsg, settings)
	parent, err := sender.SendMessage(ctx, recipientJID, parentMsg)
	if err != nil {
		return nothingSent(fmt.Errorf("Error starting the album: %v", err))
	}

	out := SendAlbumResponse{Sent: []AlbumItem{}}
	for i, item := range items {
		item.MessageContextInfo = &waProto.MessageContextInfo{MessageAssociation: &waE2E.MessageAssociation{
			AssociationType: waE2E.MessageAssociation_MEDIA_ALBUM.Enum(),
			// The chat the parent really went to, which can differ from the
			// recipient (LID or phone number).
			ParentMessageKey: client.BuildMessageKey(parent.Chat, types.EmptyJID, parent.ID),
		}}
		resp, err := sender.SendMessage(ctx, recipientJID, item)
		if err != nil {
			out.Failed, out.NotSent = paths[i], paths[i+1:]
			out.Message = fmt.Sprintf("%d of %d photos and videos were sent. Sending %s failed, and it may still have arrived: %v. Check the chat before sending any of them again.",
				i, len(paths), filepath.Base(paths[i]), err)
			return out
		}
		content := ""
		if i == 0 {
			content = caption
		}
		storeOutboundMessage(client, messageStore, storageJID, resp, content, paths[i], uploads[i], "")
		out.Sent = append(out.Sent, AlbumItem{MediaPath: paths[i], ID: resp.ID})
	}
	out.Success = true
	out.Message = fmt.Sprintf("Album of %d sent to %s", len(paths), recipient)
	return out
}

// albumHandler serves POST /api/album. sender is client, or a fake in tests.
func albumHandler(client *whatsmeow.Client, sender mediaSender, messageStore *MessageStore, allowedMediaRoots []string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req SendAlbumRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		answer := func(status int, out SendAlbumResponse) {
			fmt.Printf("← /api/album success=%v sent=%d\n", out.Success, len(out.Sent))
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(out)
		}

		paths, status, err := albumPaths(req.MediaPaths, allowedMediaRoots)
		if req.Recipient == "" {
			status, err = http.StatusBadRequest, errors.New("recipient is required")
		}
		if err != nil {
			answer(status, SendAlbumResponse{Message: fmt.Sprintf("Nothing was sent. %v", err), Sent: []AlbumItem{}})
			return
		}
		fmt.Printf("→ /api/album recipient=%q files=%d caption_len=%d\n", req.Recipient, len(paths), len(req.Caption))

		// The server's WriteTimeout would drop the answer of a longer album
		// after its files went out.
		if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(albumTimeout + albumAnswerMargin)); err != nil {
			fmt.Printf("Warning: could not extend the answer's deadline: %v\n", err)
		}
		// Not the request's context: a caller that hangs up must not cut the
		// album in half.
		ctx, cancel := context.WithTimeout(context.Background(), albumTimeout)
		defer cancel()
		out := sendAlbum(ctx, client, sender, messageStore, req.Recipient, paths, req.Caption)
		if !out.Success {
			status = http.StatusInternalServerError
		}
		answer(status, out)
	}
}
