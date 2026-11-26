package main

import (
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
)

// TestGroupRefresh_ClockSetBack verifies that an attempt recorded later than
// the clock now reads (the clock was set back, a little or far) never permits a
// query, for the same refresher and for a new one over the same database, and
// that exactly one query follows once a full gap has passed on the new clock.
func TestGroupRefresh_ClockSetBack(t *testing.T) {
	path := filepath.Join(t.TempDir(), "messages.db")
	client, _ := groupTestEnv(t)
	answer := func() []*types.GroupInfo {
		return []*types.GroupInfo{{JID: gmGroup, Participants: groupParticipants()}}
	}
	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	calls := 0
	same := refresher(client, fileStore(t, path), &now, &calls, answer)
	same.refresh()
	if calls != 1 {
		t.Fatalf("%d queries at the first attempt, want 1", calls)
	}
	for _, back := range []time.Duration{time.Second, 365 * 24 * time.Hour} {
		now = now.Add(-back)
		same.refresh()
		refresher(client, fileStore(t, path), &now, &calls, answer).refresh()
		if calls != 1 {
			t.Fatalf("the clock set back %v allowed another query (%d queries)", back, calls)
		}
	}
	now = now.Add(groupRefreshGap - time.Second)
	refresher(client, fileStore(t, path), &now, &calls, answer).refresh()
	if calls != 1 {
		t.Fatalf("a query before a full gap passed on the new clock (%d queries)", calls)
	}
	now = now.Add(time.Second)
	refresher(client, fileStore(t, path), &now, &calls, answer).refresh()
	refresher(client, fileStore(t, path), &now, &calls, answer).refresh()
	if calls != 2 {
		t.Fatalf("%d queries once a full gap passed on the new clock, want exactly 2", calls)
	}
}
