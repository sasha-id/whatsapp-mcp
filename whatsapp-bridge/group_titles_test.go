package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// TestGroupRefresh_StoresTitles verifies that a refresh stores each group's
// name without moving the chat, that a group with no name keeps the one it
// had, and that a failed query stores none.
func TestGroupRefresh_StoresTitles(t *testing.T) {
	client, ms := groupTestEnv(t)
	untitled := types.JID{User: "120363002", Server: types.GroupServer}
	last := time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC)
	for _, j := range []types.JID{gmGroup, untitled} {
		if err := ms.StoreChat(j.String(), "Old name", last); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Date(2026, 11, 26, 8, 0, 0, 0, time.UTC)
	title := "New name"
	var failWith error
	r := &groupRefresher{client: func() *whatsmeow.Client { return client }, store: ms, logger: waLog.Noop, now: func() time.Time { return now },
		fetch: func(*whatsmeow.Client, context.Context) ([]*types.GroupInfo, error) {
			return []*types.GroupInfo{{JID: gmGroup, GroupName: types.GroupName{Name: title}}, {JID: untitled}}, failWith
		}}
	check := func(when string) {
		t.Helper()
		for j, want := range map[types.JID]string{gmGroup: "New name", untitled: "Old name"} {
			var name string
			var at time.Time
			if err := ms.db.QueryRow(`SELECT name, last_message_time FROM chats WHERE jid = ?`, j.String()).Scan(&name, &at); err != nil {
				t.Fatal(err)
			}
			if name != want || !at.Equal(last) {
				t.Errorf("%s: %s = %q at %v, want %q at %v", when, j, name, at, want, last)
			}
		}
	}
	r.refresh()
	check("after a refresh")

	now = now.Add(groupRefreshGap)
	title, failWith = "Never stored", errors.New("timed out")
	r.refresh()
	check("after a failed query")
}
