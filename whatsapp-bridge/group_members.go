package main

// The members of each group the account is in, kept in messages.db so that a
// tagged group send checks its mentions, and another reader of the database
// lists a group's members, with a local read only. whatsmeow keeps no member list of
// its own. A list comes from GetJoinedGroups, asked at connect and then every
// groupRefreshInterval (never at send time, and never twice within
// groupRefreshGap, across restarts too: the attempt is recorded before the
// query), and is kept current in between from the JoinedGroup and GroupInfo
// join/leave events. Events that arrive while a query is in flight are
// replayed onto its answer, so an older answer never undoes a newer event. A
// failed refresh keeps the lists it had; group_refresh holds the last attempt
// and whether it worked, and each list's refreshed_at (unix seconds) its age.
// A list not confirmed for groupListMaxAge tags nobody until the next
// successful refresh.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

const (
	groupRefreshInterval = 6 * time.Hour
	groupRefreshGap      = 10 * time.Minute
	groupRefreshTimeout  = time.Minute
	// groupListMaxAge is how long a list stays send-authoritative after it was
	// last confirmed: four missed refreshes.
	groupListMaxAge = 24 * time.Hour
)

const groupMemberSchema = `
	CREATE TABLE IF NOT EXISTS group_lists (
		group_jid TEXT PRIMARY KEY,
		refreshed_at INTEGER NOT NULL
	);
	CREATE TABLE IF NOT EXISTS group_members (
		group_jid TEXT NOT NULL REFERENCES group_lists(group_jid) ON DELETE CASCADE,
		member_jid TEXT NOT NULL,
		phone TEXT NOT NULL DEFAULT '',
		lid TEXT NOT NULL DEFAULT '',
		PRIMARY KEY (group_jid, member_jid)
	);
	CREATE TABLE IF NOT EXISTS group_refresh (
		id INTEGER PRIMARY KEY CHECK (id = 1),
		attempted_at INTEGER NOT NULL,
		ok INTEGER NOT NULL
	);
`

// groupMember is one member as stored: its JID, and the digits of its phone
// number and of its LID, each empty when no local store has it.
type groupMember struct {
	JID, Phone, LID string
}

// groupOp is one change to the lists, applied in a transaction.
type groupOp func(tx *sql.Tx) error

// groupEvents orders event changes against a refresh: while a query is in
// flight for a store, every change applied to it is also kept, and replayed in
// order onto the query's answer.
var groupEvents = struct {
	sync.Mutex
	inFlight map[*MessageStore][]groupOp
}{inFlight: map[*MessageStore][]groupOp{}}

// memberOf reads a participant's phone and LID from the participant itself,
// then from the local LID map; the account's own user is left out.
func memberOf(client *whatsmeow.Client, p types.GroupParticipant) (groupMember, bool) {
	ctx := context.Background()
	pn, lid := p.PhoneNumber.ToNonAD(), p.LID.ToNonAD()
	switch p.JID.Server {
	case types.DefaultUserServer:
		pn = p.JID.ToNonAD()
	case types.HiddenUserServer:
		lid = p.JID.ToNonAD()
	}
	if lid.IsEmpty() && !pn.IsEmpty() {
		if l, err := client.Store.LIDs.GetLIDForPN(ctx, pn); err == nil {
			lid = l
		}
	}
	if pn.IsEmpty() && !lid.IsEmpty() {
		if n, err := client.Store.LIDs.GetPNForLID(ctx, lid); err == nil {
			pn = n
		}
	}
	if pn.IsEmpty() && lid.IsEmpty() {
		return groupMember{}, false
	}
	if own := client.Store.ID; own != nil && !pn.IsEmpty() && pn.User == own.User {
		return groupMember{}, false
	}
	if own := client.Store.LID; !own.IsEmpty() && !lid.IsEmpty() && lid.User == own.User {
		return groupMember{}, false
	}
	return groupMember{JID: p.JID.ToNonAD().String(), Phone: pn.User, LID: lid.User}, true
}

func membersOf(client *whatsmeow.Client, ps []types.GroupParticipant) []groupMember {
	var out []groupMember
	for _, p := range ps {
		if m, ok := memberOf(client, p); ok {
			out = append(out, m)
		}
	}
	return out
}

// groupLeaver is a member who left, by every form the local LID map knows:
// its JIDs and the digits of its phone number and LID. certain is false when
// the other form could not be read, so a stored row in that form may be missed.
type groupLeaver struct {
	JIDs       []string
	Phone, LID string
	certain    bool
}

func leaverOf(client *whatsmeow.Client, j types.JID) groupLeaver {
	ctx := context.Background()
	j = j.ToNonAD()
	l := groupLeaver{JIDs: []string{j.String()}, certain: true}
	switch j.Server {
	case types.DefaultUserServer:
		l.Phone = j.User
		lid, err := client.Store.LIDs.GetLIDForPN(ctx, j)
		if err != nil || lid.IsEmpty() {
			l.certain = false
		} else {
			l.LID = lid.User
			l.JIDs = append(l.JIDs, lid.ToNonAD().String())
		}
	case types.HiddenUserServer:
		l.LID = j.User
		pn, err := client.Store.LIDs.GetPNForLID(ctx, j)
		if err != nil || pn.IsEmpty() {
			l.certain = false
		} else {
			l.Phone = pn.User
			l.JIDs = append(l.JIDs, pn.ToNonAD().String())
		}
	default:
		l.certain = false
	}
	return l
}

func ensureGroupMemberSchema(db *sql.DB) error {
	if _, err := db.Exec(groupMemberSchema); err != nil {
		return fmt.Errorf("failed to create group member tables: %w", err)
	}
	return nil
}

func putGroup(tx *sql.Tx, jid string, members []groupMember, at time.Time) error {
	if _, err := tx.Exec(`INSERT INTO group_lists (group_jid, refreshed_at) VALUES (?, ?)
		ON CONFLICT (group_jid) DO UPDATE SET refreshed_at = excluded.refreshed_at`, jid, at.Unix()); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM group_members WHERE group_jid = ?`, jid); err != nil {
		return err
	}
	return insertMembers(tx, jid, members)
}

func insertMembers(tx *sql.Tx, jid string, members []groupMember) error {
	for _, m := range members {
		if _, err := tx.Exec(`INSERT INTO group_members (group_jid, member_jid, phone, lid)
			SELECT ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM group_lists WHERE group_jid = ?)
			ON CONFLICT (group_jid, member_jid) DO UPDATE SET phone = excluded.phone, lid = excluded.lid`,
			jid, m.JID, m.Phone, m.LID, jid); err != nil {
			return err
		}
	}
	return nil
}

func dropGroup(tx *sql.Tx, jid string) error {
	_, err := tx.Exec(`DELETE FROM group_lists WHERE group_jid = ?`, jid)
	return err
}

// removeMembers removes each leaver by every form it is known by. A leaver
// that matched no row and whose other form is unknown may be stored in that
// form, so the group's list is dropped (its tags refused until the next
// refresh) rather than kept with a member who may have left.
func removeMembers(tx *sql.Tx, jid string, left []groupLeaver) error {
	for _, l := range left {
		other := l.JIDs[len(l.JIDs)-1]
		res, err := tx.Exec(`DELETE FROM group_members WHERE group_jid = ? AND (member_jid IN (?, ?)
			OR (phone <> '' AND phone = ?) OR (lid <> '' AND lid = ?))`, jid, l.JIDs[0], other, l.Phone, l.LID)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 && !l.certain {
			return dropGroup(tx, jid)
		}
	}
	return nil
}

func (store *MessageStore) inTx(f func(*sql.Tx) error) error {
	tx, err := store.db.Begin()
	if err != nil {
		return err
	}
	if err := f(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// applyGroupOp applies an event's change, and keeps it for a refresh in flight.
func (store *MessageStore) applyGroupOp(op groupOp) error {
	groupEvents.Lock()
	defer groupEvents.Unlock()
	if err := store.inTx(op); err != nil {
		return err
	}
	if ops, ok := groupEvents.inFlight[store]; ok {
		groupEvents.inFlight[store] = append(ops, op)
	}
	return nil
}

// ReplaceGroups stores a full refresh: every group the account is in with its
// members, the groups it is no longer in dropped, and then the changes of
// events that arrived while the query was in flight, in order.
func (store *MessageStore) ReplaceGroups(groups map[string][]groupMember, at time.Time, replay ...groupOp) error {
	return store.inTx(func(tx *sql.Tx) error {
		rows, err := tx.Query(`SELECT group_jid FROM group_lists`)
		if err != nil {
			return err
		}
		var gone []string
		for rows.Next() {
			var jid string
			if err := rows.Scan(&jid); err != nil {
				rows.Close()
				return err
			}
			if _, ok := groups[jid]; !ok {
				gone = append(gone, jid)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, jid := range gone {
			if err := dropGroup(tx, jid); err != nil {
				return err
			}
		}
		for jid, members := range groups {
			if err := putGroup(tx, jid, members, at); err != nil {
				return err
			}
		}
		for _, op := range replay {
			if err := op(tx); err != nil {
				return err
			}
		}
		_, err = tx.Exec(`INSERT INTO group_refresh (id, attempted_at, ok) VALUES (1, ?, 1)
			ON CONFLICT (id) DO UPDATE SET attempted_at = excluded.attempted_at, ok = 1`, at.Unix())
		return err
	})
}

// ReplaceGroup stores one group's whole list (the account joined it).
func (store *MessageStore) ReplaceGroup(jid string, members []groupMember, at time.Time) error {
	return store.inTx(func(tx *sql.Tx) error { return putGroup(tx, jid, members, at) })
}

// reserveGroupRefresh records an attempt at `at` unless one was recorded
// within groupRefreshGap; false means no query may be made. An attempt
// recorded later than `at` (the clock was set back) never permits a query: the
// wait starts again at `at`, so a full gap passes on the new clock first.
func (store *MessageStore) reserveGroupRefresh(at time.Time) (bool, error) {
	res, err := store.db.Exec(`UPDATE group_refresh SET attempted_at = ? WHERE id = 1 AND attempted_at > ?`, at.Unix(), at.Unix())
	if err != nil {
		return false, err
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return false, err
	}
	res, err = store.db.Exec(`INSERT INTO group_refresh (id, attempted_at, ok) VALUES (1, ?, 0)
		ON CONFLICT (id) DO UPDATE SET attempted_at = excluded.attempted_at, ok = 0
		WHERE group_refresh.attempted_at <= ?`, at.Unix(), at.Add(-groupRefreshGap).Unix())
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// isOwn reports whether j is the account's own user.
func isOwn(client *whatsmeow.Client, j types.JID) bool {
	if own := client.Store.ID; own != nil && j.Server == types.DefaultUserServer && j.User == own.User {
		return true
	}
	own := client.Store.LID
	return !own.IsEmpty() && j.Server == types.HiddenUserServer && j.User == own.User
}

// applyGroupEvent keeps the lists current between refreshes.
func applyGroupEvent(client *whatsmeow.Client, store *MessageStore, evt interface{}, logger waLog.Logger) {
	var ops []groupOp
	switch v := evt.(type) {
	case *events.JoinedGroup:
		jid, members, at := v.JID.String(), membersOf(client, v.Participants), time.Now()
		ops = append(ops, func(tx *sql.Tx) error { return putGroup(tx, jid, members, at) })
	case *events.GroupInfo:
		jid := v.JID.String()
		left := false
		for _, j := range v.Leave {
			left = left || isOwn(client, j)
		}
		if v.Delete != nil || left {
			ops = append(ops, func(tx *sql.Tx) error { return dropGroup(tx, jid) })
			break
		}
		if len(v.Join) > 0 {
			ps := make([]types.GroupParticipant, len(v.Join))
			for i, j := range v.Join {
				ps[i] = types.GroupParticipant{JID: j}
			}
			members := membersOf(client, ps)
			ops = append(ops, func(tx *sql.Tx) error { return insertMembers(tx, jid, members) })
		}
		if len(v.Leave) > 0 {
			leavers := make([]groupLeaver, len(v.Leave))
			for i, j := range v.Leave {
				leavers[i] = leaverOf(client, j)
			}
			ops = append(ops, func(tx *sql.Tx) error { return removeMembers(tx, jid, leavers) })
		}
	}
	for _, op := range ops {
		if err := store.applyGroupOp(op); err != nil {
			logger.Warnf("Failed to update a group's member list: %v", err)
		}
	}
}

// groupRefresher asks WhatsApp for the account's groups and their members,
// through the connection's current client.
type groupRefresher struct {
	mu     sync.Mutex
	client func() *whatsmeow.Client
	fetch  func(*whatsmeow.Client, context.Context) ([]*types.GroupInfo, error)
	store  *MessageStore
	logger waLog.Logger
	now    func() time.Time
	// mono is the process's monotonic clock (nil: none), a second guard on the
	// gap that no wall clock change can move; lastQuery is its reading at the
	// last query.
	mono      func() time.Duration
	lastQuery *time.Duration
}

func newGroupRefresher(client func() *whatsmeow.Client, store *MessageStore, logger waLog.Logger) *groupRefresher {
	start := time.Now()
	return &groupRefresher{client: client, fetch: (*whatsmeow.Client).GetJoinedGroups, store: store, logger: logger, now: time.Now,
		mono: func() time.Duration { return time.Since(start) }}
}

// refresh runs one refresh unless an attempt was recorded within
// groupRefreshGap (by the database, and by this process's monotonic clock),
// or the attempt cannot be recorded; an error is logged, and
// the lists stay as they were. An answer that comes back through a client
// replaced meanwhile is dropped.
func (r *groupRefresher) refresh() {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	if r.mono != nil && r.lastQuery != nil && r.mono()-*r.lastQuery < groupRefreshGap {
		return
	}
	if ok, err := r.store.reserveGroupRefresh(now); err != nil || !ok {
		if err != nil {
			r.logger.Warnf("Group member refresh not attempted, the attempt could not be recorded: %v", err)
		}
		return
	}
	if r.mono != nil {
		at := r.mono()
		r.lastQuery = &at
	}
	client := r.client()
	groupEvents.Lock()
	groupEvents.inFlight[r.store] = []groupOp{}
	groupEvents.Unlock()
	// Whatever happens below, a panic included, the store's in-flight entry goes.
	defer func() {
		groupEvents.Lock()
		delete(groupEvents.inFlight, r.store)
		groupEvents.Unlock()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), groupRefreshTimeout)
	defer cancel()
	infos, err := r.fetch(client, ctx)
	var groups map[string][]groupMember
	if err == nil {
		groups = make(map[string][]groupMember, len(infos))
		for _, g := range infos {
			groups[g.JID.String()] = membersOf(client, g.Participants)
		}
	}
	// Deferred so that the names are stored after groupEvents is unlocked: an
	// event need not wait for them.
	defer func() {
		if err != nil {
			return
		}
		for _, g := range infos {
			if err := r.store.StoreChatName(g.JID.String(), g.Name); err != nil {
				r.logger.Warnf("Failed to store a group's name: %v", err)
			}
		}
	}()
	groupEvents.Lock()
	defer groupEvents.Unlock()
	replay := groupEvents.inFlight[r.store]
	delete(groupEvents.inFlight, r.store)
	if err == nil && r.client() != client {
		err = errors.New("the connection's client was replaced during the query")
	}
	if err == nil {
		err = r.store.ReplaceGroups(groups, now, replay...)
	}
	if err != nil {
		r.logger.Warnf("Group member refresh failed, keeping the last lists: %v", err)
	}
}

// every runs refresh each groupRefreshInterval, for the life of the process.
func (r *groupRefresher) every() {
	t := time.NewTicker(groupRefreshInterval)
	for range t.C {
		r.refresh()
	}
}

// groupMentionsKnown refuses a tagged send to a group unless every mention,
// as resolveMentionJIDs vouches for it, is in the group's local member list
// and that list was confirmed within groupListMaxAge; a group with no list
// refuses every mention.
func groupMentionsKnown(client *whatsmeow.Client, store *MessageStore, group types.JID, mentions []string) error {
	refuse := func(i int) error { return fmt.Errorf("%s: mention %d of %d", mentionUnresolved, i+1, len(mentions)) }
	var refreshed int64
	if err := store.db.QueryRow(`SELECT refreshed_at FROM group_lists WHERE group_jid = ?`, group.String()).Scan(&refreshed); err != nil {
		return refuse(0)
	}
	if time.Since(time.Unix(refreshed, 0)) > groupListMaxAge {
		return refuse(0)
	}
	for i, m := range mentions {
		vouched, err := resolveMentionJIDs(client, []string{m})
		if err != nil {
			return refuse(i)
		}
		member := false
		for _, s := range vouched {
			j, err := types.ParseJID(s)
			if err != nil {
				continue
			}
			col := "phone"
			if j.Server == types.HiddenUserServer {
				col = "lid"
			}
			var n int
			if err := store.db.QueryRow(`SELECT count(*) FROM group_members WHERE group_jid = ? AND `+col+` = ?`, group.String(), j.User).Scan(&n); err != nil {
				return refuse(i)
			}
			member = member || n > 0
		}
		if !member {
			return refuse(i)
		}
	}
	return nil
}
