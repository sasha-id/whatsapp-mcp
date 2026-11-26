package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

var (
	gmGroup  = types.JID{User: "120363001", Server: types.GroupServer}
	gmOwnPN  = types.JID{User: "6280000000", Server: types.DefaultUserServer}
	gmOwnLID = types.JID{User: "100000000000001", Server: types.HiddenUserServer}
	// Dewi: a phone participant whose LID the local map knows.
	gmDewiPN  = types.JID{User: "628111000111", Server: types.DefaultUserServer}
	gmDewiLID = types.JID{User: "211111111111111", Server: types.HiddenUserServer}
	// Eko: a LID participant whose phone the participant itself carries.
	gmEkoPN  = types.JID{User: "628222000222", Server: types.DefaultUserServer}
	gmEkoLID = types.JID{User: "222222222222222", Server: types.HiddenUserServer}
	// Fajar: a LID participant with no phone anywhere local.
	gmFajarLID = types.JID{User: "233333333333333", Server: types.HiddenUserServer}
)

func groupTestEnv(t *testing.T) (*whatsmeow.Client, *MessageStore) {
	t.Helper()
	ms := newTestMessageStore(t)
	if err := ensureGroupMemberSchema(ms.db); err != nil {
		t.Fatal(err)
	}
	if _, err := ms.db.Exec("PRAGMA foreign_keys = ON"); err != nil {
		t.Fatal(err)
	}
	lids := &mockLIDStore{
		lidByPN: map[types.JID]types.JID{gmDewiPN: gmDewiLID, gmEkoPN: gmEkoLID},
		pnByLID: map[types.JID]types.JID{gmDewiLID: gmDewiPN, gmEkoLID: gmEkoPN},
	}
	client := newTestClientWithSelf(lids, gmOwnPN)
	client.Store.LID = gmOwnLID
	client.Store.Contacts = &mockContactStore{found: map[types.JID]bool{gmFajarLID: true}}
	return client, ms
}

func groupParticipants() []types.GroupParticipant {
	return []types.GroupParticipant{
		{JID: gmOwnLID, PhoneNumber: gmOwnPN},
		{JID: gmDewiPN},
		{JID: gmEkoLID, PhoneNumber: gmEkoPN},
		{JID: gmFajarLID},
	}
}

func storedMembers(t *testing.T, ms *MessageStore, group string) []string {
	t.Helper()
	rows, err := ms.db.Query(`SELECT member_jid || ' ' || phone || ' ' || lid FROM group_members WHERE group_jid = ? ORDER BY member_jid`, group)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	return out
}

func listed(t *testing.T, ms *MessageStore, group string) bool {
	t.Helper()
	var n int
	if err := ms.db.QueryRow(`SELECT count(*) FROM group_lists WHERE group_jid = ?`, group).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n == 1
}

// TestGroupMembers_Stored verifies that each member is kept with its phone and
// LID digits from the participant or the local LID map, and that the account's
// own user is left out.
func TestGroupMembers_Stored(t *testing.T) {
	client, ms := groupTestEnv(t)
	if err := ms.ReplaceGroups(map[string][]groupMember{gmGroup.String(): membersOf(client, groupParticipants())}, time.Now()); err != nil {
		t.Fatal(err)
	}
	want := []string{
		gmEkoLID.String() + " " + gmEkoPN.User + " " + gmEkoLID.User,
		gmFajarLID.String() + "  " + gmFajarLID.User,
		gmDewiPN.String() + " " + gmDewiPN.User + " " + gmDewiLID.User,
	}
	if got := storedMembers(t, ms, gmGroup.String()); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("members = %q, want %q", got, want)
	}
}

// TestGroupMembers_RefreshReplaces verifies that a refresh replaces each
// group's list, drops a group the account is no longer in, and that a failed
// refresh keeps the lists and records the failure; refreshes within the gap
// do not ask again.
func TestGroupMembers_RefreshReplaces(t *testing.T) {
	client, ms := groupTestEnv(t)
	other := types.JID{User: "120363002", Server: types.GroupServer}
	now := time.Date(2026, 11, 26, 8, 0, 0, 0, time.UTC)
	calls := 0
	answer := []*types.GroupInfo{
		{JID: gmGroup, Participants: groupParticipants()},
		{JID: other, Participants: []types.GroupParticipant{{JID: gmDewiPN}}},
	}
	var failWith error
	r := &groupRefresher{client: func() *whatsmeow.Client { return client }, store: ms, logger: waLog.Noop, now: func() time.Time { return now },
		fetch: func(*whatsmeow.Client, context.Context) ([]*types.GroupInfo, error) {
			calls++
			if failWith != nil {
				return nil, failWith
			}
			return answer, nil
		}}
	r.refresh()
	if !listed(t, ms, other.String()) || len(storedMembers(t, ms, gmGroup.String())) != 3 {
		t.Fatalf("first refresh did not store both groups")
	}
	r.refresh()
	if calls != 1 {
		t.Fatalf("a refresh within the gap asked again (%d calls)", calls)
	}

	// Dewi left the first group and the account left the second.
	now = now.Add(groupRefreshGap)
	answer = []*types.GroupInfo{{JID: gmGroup, Participants: []types.GroupParticipant{{JID: gmEkoLID, PhoneNumber: gmEkoPN}}}}
	r.refresh()
	if got := storedMembers(t, ms, gmGroup.String()); len(got) != 1 || !strings.HasPrefix(got[0], gmEkoLID.String()) {
		t.Fatalf("after refresh members = %q", got)
	}
	if listed(t, ms, other.String()) || len(storedMembers(t, ms, other.String())) != 0 {
		t.Fatalf("a group the account left kept its list")
	}

	now = now.Add(groupRefreshGap)
	failWith = errors.New("timed out")
	r.refresh()
	if calls != 3 || len(storedMembers(t, ms, gmGroup.String())) != 1 {
		t.Fatalf("a failed refresh changed the lists (%d calls)", calls)
	}
	var ok bool
	var at int64
	if err := ms.db.QueryRow(`SELECT ok, attempted_at FROM group_refresh WHERE id = 1`).Scan(&ok, &at); err != nil || ok || at != now.Unix() {
		t.Fatalf("group_refresh = %v %v %v, want a failed attempt at %v", ok, at, err, now.Unix())
	}
	var refreshed int64
	if err := ms.db.QueryRow(`SELECT refreshed_at FROM group_lists WHERE group_jid = ?`, gmGroup.String()).Scan(&refreshed); err != nil || refreshed != now.Add(-groupRefreshGap).Unix() {
		t.Fatalf("refreshed_at = %v %v, want the last good refresh", refreshed, err)
	}
}

// TestGroupMembers_Events verifies the lists between refreshes: joining a
// group stores its list, a join or leave changes it in whichever form it names
// the member, the account's own leave forgets the group, and a group with no
// list gets none from a join.
func TestGroupMembers_Events(t *testing.T) {
	client, ms := groupTestEnv(t)
	g := gmGroup.String()
	apply := func(evt interface{}) { applyGroupEvent(client, ms, evt, waLog.Noop) }
	apply(&events.JoinedGroup{GroupInfo: types.GroupInfo{JID: gmGroup, Participants: []types.GroupParticipant{{JID: gmOwnPN}, {JID: gmDewiPN}}}})
	if got := storedMembers(t, ms, g); len(got) != 1 {
		t.Fatalf("joined group members = %q", got)
	}
	apply(&events.GroupInfo{JID: gmGroup, Join: []types.JID{gmEkoLID}})
	// Dewi leaves under her LID; she was stored under her phone JID.
	apply(&events.GroupInfo{JID: gmGroup, Leave: []types.JID{gmDewiLID}})
	if got := storedMembers(t, ms, g); len(got) != 1 || got[0] != gmEkoLID.String()+" "+gmEkoPN.User+" "+gmEkoLID.User {
		t.Fatalf("after join and leave members = %q", got)
	}
	apply(&events.GroupInfo{JID: gmGroup, Leave: []types.JID{gmEkoPN}})
	if got := storedMembers(t, ms, g); len(got) != 0 || !listed(t, ms, g) {
		t.Fatalf("a leave by phone left %q (listed %v)", got, listed(t, ms, g))
	}
	apply(&events.GroupInfo{JID: gmGroup, Leave: []types.JID{gmOwnLID}})
	if listed(t, ms, g) {
		t.Fatalf("the account's own leave kept the group's list")
	}
	apply(&events.GroupInfo{JID: gmGroup, Join: []types.JID{gmDewiPN}})
	if listed(t, ms, g) || len(storedMembers(t, ms, g)) != 0 {
		t.Fatalf("a join made a list for a group the bridge has none for")
	}
}

// TestGroupMentionsKnown verifies that a tagged group send needs every mention
// in the group's local list, matched by phone or LID whichever form the
// mention and the member are in, and that a group with no list refuses all.
func TestGroupMentionsKnown(t *testing.T) {
	client, ms := groupTestEnv(t)
	if err := groupMentionsKnown(client, ms, gmGroup, []string{gmDewiPN.User}); err == nil || err.Error() != "Mention unresolved: mention 1 of 1" {
		t.Fatalf("a group with no list: %v", err)
	}
	members := membersOf(client, []types.GroupParticipant{{JID: gmDewiLID}, {JID: gmFajarLID}, {JID: gmEkoPN}})
	if err := ms.ReplaceGroup(gmGroup.String(), members, time.Now()); err != nil {
		t.Fatal(err)
	}
	ok := [][]string{
		{gmDewiPN.User},       // bare phone digits; the member is stored under its LID
		{gmDewiPN.String()},   // a phone JID
		{gmFajarLID.String()}, // a LID with no phone
		{gmEkoLID.String()},   // a LID whose member is stored under its phone
		{gmEkoPN.User, gmDewiPN.User},
	}
	for _, m := range ok {
		if err := groupMentionsKnown(client, ms, gmGroup, m); err != nil {
			t.Errorf("groupMentionsKnown(%v) = %v", m, err)
		}
	}
	applyGroupEvent(client, ms, &events.GroupInfo{JID: gmGroup, Leave: []types.JID{gmEkoPN}}, waLog.Noop)
	refused := []struct {
		mentions []string
		want     string
	}{
		{[]string{gmDewiPN.User, gmEkoPN.User}, "Mention unresolved: mention 2 of 2"}, // Eko left
		{[]string{"628999000999"}, "Mention unresolved: mention 1 of 1"},              // never vouched for
	}
	for _, tc := range refused {
		if err := groupMentionsKnown(client, ms, gmGroup, tc.mentions); err == nil || err.Error() != tc.want {
			t.Errorf("groupMentionsKnown(%v) = %v, want %q", tc.mentions, err, tc.want)
		}
	}
	other := types.JID{User: "120363009", Server: types.GroupServer}
	if err := groupMentionsKnown(client, ms, other, []string{gmDewiPN.User}); err == nil {
		t.Errorf("a member of another group passed")
	}
}

// TestGroupRefresh_MonotonicGuard verifies that a refresher does not query
// twice within the gap by its own monotonic clock, even when the database
// would allow it (its attempt row was lost), and that a panic during the query
// leaves no in-flight entry for the store.
func TestGroupRefresh_MonotonicGuard(t *testing.T) {
	client, ms := groupTestEnv(t)
	now := time.Now()
	var elapsed time.Duration
	calls := 0
	r := refresher(client, ms, &now, &calls, func() []*types.GroupInfo {
		return []*types.GroupInfo{{JID: gmGroup, Participants: groupParticipants()}}
	})
	r.mono = func() time.Duration { return elapsed }
	r.refresh()
	if _, err := ms.db.Exec(`DELETE FROM group_refresh`); err != nil {
		t.Fatal(err)
	}
	elapsed = groupRefreshGap - time.Second
	r.refresh()
	if calls != 1 {
		t.Fatalf("a second query within the gap by the monotonic clock (%d queries)", calls)
	}
	elapsed = groupRefreshGap
	r.fetch = func(*whatsmeow.Client, context.Context) ([]*types.GroupInfo, error) {
		calls++
		panic("conversion failed")
	}
	func() {
		defer func() { _ = recover() }()
		r.refresh()
	}()
	groupEvents.Lock()
	_, left := groupEvents.inFlight[ms]
	groupEvents.Unlock()
	if calls != 2 || left {
		t.Fatalf("after a panic during the query: %d queries, in-flight entry left %v", calls, left)
	}
}

// TestGroupMembers_LeaveLookupErrorAndDuplicate verifies that a leave whose
// other form cannot be looked up removes the member when its own form matches
// and drops the list when it matches no one, and that a duplicate leave of a
// member known in both forms keeps the list.
func TestGroupMembers_LeaveLookupErrorAndDuplicate(t *testing.T) {
	client, ms := groupTestEnv(t)
	if err := ms.ReplaceGroups(map[string][]groupMember{gmGroup.String(): membersOf(client, groupParticipants())}, time.Now()); err != nil {
		t.Fatal(err)
	}
	leave := func(j types.JID) {
		applyGroupEvent(client, ms, &events.GroupInfo{JID: gmGroup, Leave: []types.JID{j}}, waLog.Noop)
	}
	leave(gmDewiPN)
	leave(gmDewiPN)
	if hasMember(t, ms, gmDewiPN.String()) || !listed(t, ms, gmGroup.String()) {
		t.Fatalf("a duplicate leave of a member known in both forms dropped the list or kept the member")
	}
	lids := client.Store.LIDs.(*mockLIDStore)
	client.Store.LIDs = &failingLIDStore{mockLIDStore: *lids, failLID: true}
	leave(gmFajarLID)
	if hasMember(t, ms, gmFajarLID.String()) || !listed(t, ms, gmGroup.String()) {
		t.Fatalf("a leave matching its own form was not applied when its other form could not be looked up")
	}
	leave(gmHanaLID)
	if listed(t, ms, gmGroup.String()) {
		t.Fatalf("a leave matching no one whose other form could not be looked up kept the list")
	}
}
