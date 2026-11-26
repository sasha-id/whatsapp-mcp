package main

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

var (
	// Gita joins while a refresh is in flight.
	gmGitaPN = types.JID{User: "628444000444", Server: types.DefaultUserServer}
	// Hana and Ina: members whose other form the LID map learns only after the list was stored.
	gmHanaPN  = types.JID{User: "628555000555", Server: types.DefaultUserServer}
	gmHanaLID = types.JID{User: "255555555555555", Server: types.HiddenUserServer}
	gmInaPN   = types.JID{User: "628666000666", Server: types.DefaultUserServer}
	gmInaLID  = types.JID{User: "266666666666666", Server: types.HiddenUserServer}
)

func hasMember(t *testing.T, ms *MessageStore, jid string) bool {
	t.Helper()
	var n int
	if err := ms.db.QueryRow(`SELECT count(*) FROM group_members WHERE group_jid = ? AND member_jid = ?`, gmGroup.String(), jid).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n > 0
}

// refresher answers each query with fetch, counting the queries in *calls.
func refresher(client *whatsmeow.Client, ms *MessageStore, now *time.Time, calls *int, fetch func() []*types.GroupInfo) *groupRefresher {
	return &groupRefresher{client: func() *whatsmeow.Client { return client }, store: ms, logger: waLog.Noop, now: func() time.Time { return *now },
		fetch: func(*whatsmeow.Client, context.Context) ([]*types.GroupInfo, error) {
			*calls++
			return fetch(), nil
		}}
}

// TestGroupRefresh_EventsDuringQuery verifies that an event applied while a
// query is in flight is not undone by the query's older answer: a leave, the
// account's own leave and a join.
func TestGroupRefresh_EventsDuringQuery(t *testing.T) {
	now := time.Now()
	older := func() []*types.GroupInfo {
		return []*types.GroupInfo{{JID: gmGroup, Participants: groupParticipants()}}
	}
	cases := []struct {
		name  string
		event *events.GroupInfo
		check func(t *testing.T, ms *MessageStore)
	}{
		{"leave", &events.GroupInfo{JID: gmGroup, Leave: []types.JID{gmDewiPN}}, func(t *testing.T, ms *MessageStore) {
			if hasMember(t, ms, gmDewiPN.String()) {
				t.Fatalf("the query's older answer brought back a member who left")
			}
		}},
		{"own leave", &events.GroupInfo{JID: gmGroup, Leave: []types.JID{gmOwnLID}}, func(t *testing.T, ms *MessageStore) {
			if listed(t, ms, gmGroup.String()) {
				t.Fatalf("the query's older answer brought back a group the account left")
			}
		}},
		{"join", &events.GroupInfo{JID: gmGroup, Join: []types.JID{gmGitaPN}}, func(t *testing.T, ms *MessageStore) {
			if !hasMember(t, ms, gmGitaPN.String()) {
				t.Fatalf("the query's older answer dropped a member who joined")
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, ms := groupTestEnv(t)
			if err := ms.ReplaceGroups(map[string][]groupMember{gmGroup.String(): membersOf(client, groupParticipants())}, now.Add(-time.Hour)); err != nil {
				t.Fatal(err)
			}
			calls := 0
			r := refresher(client, ms, &now, &calls, func() []*types.GroupInfo {
				applyGroupEvent(client, ms, tc.event, waLog.Noop)
				return older()
			})
			r.refresh()
			if calls != 1 {
				t.Fatalf("%d queries, want 1", calls)
			}
			tc.check(t, ms)
		})
	}
}

// TestGroupRefresh_ReplacedClient verifies that an answer through a client
// replaced while it was asked is dropped, and that no second query follows at once.
func TestGroupRefresh_ReplacedClient(t *testing.T) {
	client, ms := groupTestEnv(t)
	now := time.Now()
	current := client
	calls := 0
	r := &groupRefresher{client: func() *whatsmeow.Client { return current }, store: ms, logger: waLog.Noop, now: func() time.Time { return now },
		fetch: func(*whatsmeow.Client, context.Context) ([]*types.GroupInfo, error) {
			calls++
			current = newTestClientWithSelf(&mockLIDStore{}, gmOwnPN)
			return []*types.GroupInfo{{JID: gmGroup, Participants: groupParticipants()}}, nil
		}}
	r.refresh()
	if listed(t, ms, gmGroup.String()) {
		t.Fatalf("an answer through a replaced client was stored")
	}
	r.refresh()
	if calls != 1 {
		t.Fatalf("%d queries, want 1: a dropped answer must not cause another query at once", calls)
	}
}

// TestGroupMembers_LeaveInTheOtherForm verifies that a leave named in the form
// the member was not stored in removes it once the local LID map knows both
// forms, in both directions, and that a leave whose other form is unknown and
// that matches no row drops the group's list instead of keeping the member.
func TestGroupMembers_LeaveInTheOtherForm(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name          string
		stored, leave types.JID
		learn         bool
	}{
		{"stored by phone, leaves by LID", gmHanaPN, gmHanaLID, true},
		{"stored by LID, leaves by phone", gmInaLID, gmInaPN, true},
		{"stored by phone, leaves by an unknown LID", gmHanaPN, gmHanaLID, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, ms := groupTestEnv(t)
			ps := append(groupParticipants(), types.GroupParticipant{JID: tc.stored})
			if err := ms.ReplaceGroups(map[string][]groupMember{gmGroup.String(): membersOf(client, ps)}, now); err != nil {
				t.Fatal(err)
			}
			if tc.learn {
				lids := client.Store.LIDs.(*mockLIDStore)
				lids.lidByPN[gmHanaPN], lids.pnByLID[gmHanaLID] = gmHanaLID, gmHanaPN
				lids.lidByPN[gmInaPN], lids.pnByLID[gmInaLID] = gmInaLID, gmInaPN
			}
			applyGroupEvent(client, ms, &events.GroupInfo{JID: gmGroup, Leave: []types.JID{tc.leave}}, waLog.Noop)
			if tc.learn {
				if hasMember(t, ms, tc.stored.String()) || !listed(t, ms, gmGroup.String()) {
					t.Fatalf("the member who left stayed (listed %v)", listed(t, ms, gmGroup.String()))
				}
				if !hasMember(t, ms, gmDewiPN.String()) {
					t.Fatalf("another member was removed")
				}
				return
			}
			if listed(t, ms, gmGroup.String()) {
				t.Fatalf("a leave that matched no one and could not be resolved kept the group's list")
			}
		})
	}
}

func fileStore(t *testing.T, path string) *MessageStore {
	t.Helper()
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := ensureGroupMemberSchema(db); err != nil {
		t.Fatal(err)
	}
	return &MessageStore{db: db}
}

// TestGroupRefresh_GapSurvivesRestart verifies that the query gap holds across
// two refreshers over the same database (a restart), also after an attempt that
// never finished, and that no query is made when the attempt cannot be recorded.
func TestGroupRefresh_GapSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "messages.db")
	client, _ := groupTestEnv(t)
	now := time.Now()
	calls := 0
	answer := func() []*types.GroupInfo {
		return []*types.GroupInfo{{JID: gmGroup, Participants: groupParticipants()}}
	}

	refresher(client, fileStore(t, path), &now, &calls, answer).refresh()
	refresher(client, fileStore(t, path), &now, &calls, answer).refresh()
	if calls != 1 {
		t.Fatalf("a restarted bridge queried again within the gap (%d queries)", calls)
	}

	// The next attempt dies during its query (the process is killed); the restarted bridge must still wait.
	now = now.Add(groupRefreshGap)
	func() {
		defer func() { _ = recover() }()
		refresher(client, fileStore(t, path), &now, &calls, func() []*types.GroupInfo { panic("killed during the query") }).refresh()
	}()
	refresher(client, fileStore(t, path), &now, &calls, answer).refresh()
	if calls != 2 {
		t.Fatalf("a restart after an unfinished attempt queried again within the gap (%d queries)", calls)
	}
	now = now.Add(groupRefreshGap)
	refresher(client, fileStore(t, path), &now, &calls, answer).refresh()
	if calls != 3 {
		t.Fatalf("no query once the gap passed (%d queries)", calls)
	}

	closed := fileStore(t, filepath.Join(t.TempDir(), "closed.db"))
	_ = closed.db.Close()
	now = now.Add(groupRefreshGap)
	refresher(client, closed, &now, &calls, answer).refresh()
	if calls != 3 {
		t.Fatalf("a query was made although its attempt could not be recorded")
	}
}

// TestGroupMentionsKnown_MaxAge verifies that a list last confirmed more than
// groupListMaxAge ago tags nobody, that it is kept, and that the next
// successful refresh makes it usable again.
func TestGroupMentionsKnown_MaxAge(t *testing.T) {
	client, ms := groupTestEnv(t)
	members := membersOf(client, groupParticipants())
	if err := ms.ReplaceGroup(gmGroup.String(), members, time.Now().Add(-24*time.Hour+time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := groupMentionsKnown(client, ms, gmGroup, []string{gmDewiPN.User}); err != nil {
		t.Fatalf("a list confirmed just under 24 hours ago: %v", err)
	}
	if err := ms.ReplaceGroup(gmGroup.String(), members, time.Now().Add(-24*time.Hour-time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := groupMentionsKnown(client, ms, gmGroup, []string{gmDewiPN.User}); err == nil || err.Error() != "Mention unresolved: mention 1 of 1" {
		t.Fatalf("a list confirmed just over 24 hours ago: %v", err)
	}
	if !hasMember(t, ms, gmDewiPN.String()) {
		t.Fatalf("an expired list was not kept")
	}
	now := time.Now()
	calls := 0
	refresher(client, ms, &now, &calls, func() []*types.GroupInfo {
		return []*types.GroupInfo{{JID: gmGroup, Participants: groupParticipants()}}
	}).refresh()
	if err := groupMentionsKnown(client, ms, gmGroup, []string{gmDewiPN.User}); err != nil {
		t.Fatalf("after a successful refresh: %v", err)
	}
}
