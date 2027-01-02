package index

import (
	"context"
	"database/sql"
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/taunote/tau-sync-server/internal/config"
)

type archiveRequest struct {
	Members       []string                 `json:"members"`
	DataScope     *config.ArchiveDataScope `json:"dataScope"`
	SchemaHistory string                   `json:"schemaHistory"`
	Digest        string                   `json:"digest"`
	Command       string                   `json:"command"`
	Cursor        string                   `json:"cursor"`
	Scope         config.ArchiveScope      `json:"scope"`
	Pin           *struct {
		Target string `json:"target"`
		Root   string `json:"root"`
	} `json:"pin"`
	Task     *archiveTask `json:"task"`
	Actor    string       `json:"actor"`
	Frame    string       `json:"frame"`
	Sequence string       `json:"sequence"`
	Target   string       `json:"target"`
	Parent   string       `json:"parent"`
	Revision int64        `json:"revision"`
	Root     string       `json:"root"`
}

func (l *archiveLedger) member(actor string) bool { return slices.Contains(l.Head.Members, actor) }
func (l *archiveLedger) changeMembers(members []string) {
	slices.Sort(members)
	l.Head.Members = members
	l.invalidateTask()
}
func (l *archiveLedger) invalidateTask() {
	h := &l.Head
	h.Revision++
	if h.Task != nil {
		h.Reclaimed = false
	}
	h.Task = nil
}
func (l *archiveLedger) settled(candidate archiveVector) bool {
	for _, actor := range l.Head.Members {
		report := l.Reports[actor]
		if l.Pending[actor] || !report.Settled || !report.Applied.covers(candidate) {
			return false
		}
	}
	return true
}
func (l *archiveLedger) admissible(actor string, n int64) bool {
	floor := l.Head.Covered
	if l.Head.Task != nil {
		floor = l.Head.Task.Candidate
	}
	last := l.Reports[actor]
	return n > floor.sequence(actor) && (!last.Settled || n > last.Applied.sequence(actor))
}

const archiveJoinLease = 15 * time.Minute

// A pre-upgrade join has no trustworthy start time. Give it a full lease.
// Never drop the credential binding: a retry must prove the same actor and current root.
func (s *archiveStore) refreshJoins(tx *sql.Tx, l *archiveLedger, now time.Time) error {
	changed := l.JoinExpires == nil
	if changed {
		l.JoinExpires = map[string]int64{}
		rows, err := tx.Query("SELECT actor FROM archive_holds WHERE namespace=? AND object='join'", s.control())
		if err != nil {
			return err
		}
		for rows.Next() {
			var actor string
			if err = rows.Scan(&actor); err != nil {
				rows.Close()
				return err
			}
			l.JoinExpires[actor] = now.Add(archiveJoinLease).UnixMilli()
		}
		if err = rows.Close(); err != nil {
			return err
		}
		if err = rows.Err(); err != nil {
			return err
		}
	}
	for actor, expires := range l.JoinExpires {
		if expires > now.UnixMilli() {
			continue
		}
		delete(l.JoinExpires, actor)
		changed = true
		_, reported := l.Reports[actor]
		if reported || l.Pending[actor] || l.Head.Covered.sequence(actor) > 0 || !l.member(actor) || slices.Contains(s.fixedMembers, actor) {
			continue
		}
		// Acquiring a field hold or writing even a single frame wins over expiry.
		result, err := tx.Exec(`DELETE FROM archive_holds WHERE namespace=?1 AND actor=?2 AND object='join'
			AND NOT EXISTS(SELECT 1 FROM archive_tail WHERE namespace=?1 AND actor=?2)
			AND NOT EXISTS(SELECT 1 FROM archive_holds WHERE namespace=?1 AND actor=?2 AND object<>'join')`, s.control(), actor)
		if err != nil {
			return err
		}
		if count, err := result.RowsAffected(); err != nil {
			return err
		} else if count > 0 {
			if len(l.Head.Members) <= 1 {
				return ErrArchiveInvalid
			}
			l.changeMembers(slices.DeleteFunc(l.Head.Members, func(a string) bool { return a == actor }))
		}
	}
	if changed {
		return s.save(tx, l)
	}
	return nil
}

func (s *archiveStore) register(tx *sql.Tx, l *archiveLedger, digest, issuer string, r archiveRequest, now time.Time) error {
	h := &l.Head
	if h.Committed == nil && h.Parent != h.Checkpoint {
		return ErrArchiveInvalid
	}
	if h.Committed != nil || r.Pin != nil {
		if r.Pin == nil || h.Committed == nil || r.Pin.Target != h.Target || r.Pin.Root != h.Parent {
			return ErrArchiveInvalid
		}
	}
	if !config.ValidActor(r.Actor) || l.Retired[r.Actor] {
		return ErrArchiveDenied
	}
	if issuer == "" {
		if l.member(r.Actor) || slices.Contains(slices.Collect(maps.Values(l.Credentials)), r.Actor) {
			return ErrArchiveDenied
		}
		l.Credentials[digest] = r.Actor
	} else if issuer != r.Actor {
		return ErrArchiveDenied
	}
	if !l.member(r.Actor) {
		l.changeMembers(append(h.Members, r.Actor))
	} else if _, temporary := l.JoinExpires[r.Actor]; !temporary {
		return nil
	}
	l.JoinExpires[r.Actor] = now.Add(archiveJoinLease).UnixMilli()
	if _, err := tx.Exec("INSERT OR IGNORE INTO archive_holds VALUES(?,?,?)", s.control(), r.Actor, "join"); err != nil {
		return err
	}
	return s.save(tx, l)
}
func (s *archiveStore) stage(tx *sql.Tx, l *archiveLedger, issuer string, r archiveRequest) error {
	h := l.Head
	n, err := archiveCounter(r.Sequence, false)
	if err != nil || h.Target != r.Target || h.Parent != r.Parent || h.Revision != r.Revision || !archiveDigest.MatchString(r.Frame) {
		return ErrArchiveInvalid
	}
	var present bool
	if err = tx.QueryRow("SELECT EXISTS(SELECT 1 FROM objects WHERE namespace=? AND key=?)", s.namespace, s.data+"events/"+r.Frame+".bin").Scan(&present); err != nil {
		return err
	}
	if present {
		return nil
	}
	if r.Actor != issuer || !l.admissible(issuer, n) {
		return ErrArchiveDenied
	}
	_, err = tx.Exec("INSERT OR IGNORE INTO archive_holds VALUES(?,?,?)", s.control(), issuer, r.Frame)
	return err
}

func (s *archiveStore) claim(tx *sql.Tx, l *archiveLedger, issuer string, t *archiveTask) error {
	if l.Head.Task != nil {
		return nil
	}
	if t == nil || !s.canPublish(l, t) {
		return ErrArchiveInvalid
	}
	parent := l.Head.archiveParent
	parent.ArchiveScope = t.ArchiveScope
	if !reflect.DeepEqual(t.archiveParent, parent) || issuer != t.Owner ||
		!archiveRound.MatchString(t.Round) || t.Compact && !l.Head.Reclaimed ||
		!t.Candidate.valid() || !l.settled(t.Candidate) || !t.Candidate.covers(t.Covered) || t.Covered.covers(t.Candidate) {
		return ErrArchiveInvalid
	}
	if _, err := s.checkBoundary(tx, l, t.Candidate); err != nil {
		return err
	}
	l.Head.Task = t
	return s.save(tx, l)
}

// A candidate must be an unbroken prefix of the actual published frames. No
// newly arrived, low-clock frame can be hidden below the committed boundary.
func (s *archiveStore) checkBoundary(tx *sql.Tx, l *archiveLedger, candidate archiveVector) (int64, error) {
	clock := l.Clock
	rows, err := tx.Query("SELECT actor,sequence,clock FROM archive_tail WHERE namespace=? ORDER BY actor,sequence", s.control())
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	seen := map[string]int64{}
	var firstTail int64
	for rows.Next() {
		var actor string
		var seq, stamp int64
		if err = rows.Scan(&actor, &seq, &stamp); err != nil {
			return 0, err
		}
		if seq > candidate.sequence(actor) {
			if firstTail == 0 || stamp < firstTail {
				firstTail = stamp
			}
			continue
		}
		if seq-l.Head.Covered.sequence(actor) != seen[actor]+1 {
			return 0, ErrArchiveInvalid
		}
		seen[actor]++
		clock = max(clock, stamp)
	}
	if err = rows.Err(); err != nil {
		return 0, err
	}
	for actor := range candidate {
		if candidate.sequence(actor)-l.Head.Covered.sequence(actor) != seen[actor] {
			return 0, ErrArchiveInvalid
		}
	}
	if clock <= l.Clock || firstTail != 0 && firstTail <= clock {
		return 0, ErrArchiveInvalid
	}
	return clock, nil
}

func (s *archiveStore) commit(ctx context.Context, tx *sql.Tx, l *archiveLedger, issuer string, r archiveRequest, now int64) error {
	h := &l.Head
	t := h.Task
	if t == nil || !s.canPublish(l, t) || t.Owner != issuer || !reflect.DeepEqual(t, r.Task) || !l.settled(t.Candidate) || !archiveDigest.MatchString(r.Root) || r.Root == h.Parent {
		return ErrArchiveInvalid
	}
	clock, err := s.checkBoundary(tx, l, t.Candidate)
	if err != nil {
		return err
	}
	get := s.reader(ctx, tx)
	raw, err := get(s.root + "archive-v1/roots/" + r.Root + ".bin")
	if err != nil || archiveHash(raw) != r.Root {
		return ErrArchiveInvalid
	}
	var doc struct {
		Header struct {
			Covered archiveVector `json:"covered"`
		} `json:"header"`
		Covered archiveVector `json:"covered"`
		Clock   string        `json:"clock"`
		Task    archiveTask   `json:"task"`
	}
	if json.Unmarshal(raw, &doc) != nil || !reflect.DeepEqual(*t, doc.Task) {
		return ErrArchiveInvalid
	}
	if stamp, err := archiveCounter(doc.Clock, false); err != nil || stamp != clock {
		return ErrArchiveInvalid
	}
	task, err := archiveCanonical(t)
	if err != nil {
		return err
	}
	coverage := doc.Header.Covered
	if t.Objects {
		coverage = doc.Covered
	}
	required := map[string]bool{}
	rows, err := tx.Query("SELECT digest,actor,sequence,clock FROM archive_tail WHERE namespace=?", s.control())
	if err != nil {
		return err
	}
	for rows.Next() {
		var digest, actor string
		var sequence, stamp int64
		if err = rows.Scan(&digest, &actor, &sequence, &stamp); err != nil {
			rows.Close()
			return err
		}
		// A removed member may have uploaded an edit but never announced it.
		if l.Retired[actor] && coverage.sequence(actor) < sequence {
			rows.Close()
			return ErrArchiveInvalid
		}
		if stamp <= clock || l.Retired[actor] {
			required[digest] = true
		}
	}
	if err = rows.Close(); err != nil {
		return err
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if _, err = verifyArchiveClosure(s.root, task, r.Root, get, func(digest string) error { delete(required, digest); return nil }); err != nil || len(required) > 0 {
		return ErrArchiveInvalid
	}
	if _, err = tx.Exec("DELETE FROM archive_tail WHERE namespace=? AND clock<=?", s.control(), clock); err != nil {
		return err
	}
	h.Committed = &archiveCommit{Task: *t, Root: r.Root}
	h.Covered = t.Candidate
	h.Reclaimed = false
	h.Parent = r.Root
	h.Task = nil
	h.Since = now
	l.Clock = clock
	return s.save(tx, l)
}

func (i *SQLiteIndex) Archive(ctx context.Context, ns string, raw []byte) (any, Mutation, error) {
	var r archiveRequest
	if archiveDecode(raw, &r) != nil {
		return nil, Mutation{}, ErrArchiveInvalid
	}
	s := i.archives[ns]
	tx, err := i.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, Mutation{}, err
	}
	defer tx.Rollback()
	if s == nil {
		var reply any
		s, reply, err = i.automatic(ctx, tx, ns, r)
		if err != nil {
			return nil, Mutation{}, err
		}
		if reply != nil {
			if err = tx.Commit(); err != nil {
				return nil, Mutation{}, err
			}
			return reply, Mutation{}, nil
		}
	}
	var l *archiveLedger
	var issuer string
	if s.automatic && (r.Command == "read" || r.Command == "check") {
		l, err = s.load(ctx, tx)
	} else {
		l, issuer, err = s.authorized(ctx, tx)
	}
	if err != nil {
		return nil, Mutation{}, err
	}
	if r.Command == "capability" {
		if r.Root != s.root {
			return nil, Mutation{}, ErrArchiveDenied
		}
		if l.Pending[issuer] {
			return map[string]any{"archive": 1, "requiresAck": true}, Mutation{}, nil
		}
		return map[string]int{"archive": 1}, Mutation{}, nil
	}
	if !l.sameLibrary(r.Scope) || (r.Command == "claim" || r.Command == "commit") && (r.Task == nil || r.Task.ArchiveScope != r.Scope) {
		return nil, Mutation{}, ErrArchiveInvalid
	}
	now := i.Now()
	if err = s.refreshJoins(tx, l, now); err != nil {
		return nil, Mutation{}, err
	}
	if r.Command == "check" {
		credential := automaticCredential(ctx)
		if !s.automatic || credential == "" {
			return nil, Mutation{}, ErrArchiveDenied
		}
		if l.retiredDevice(credential, r.Actor) {
			return map[string]bool{"active": true, "retired": true}, Mutation{}, nil
		}
		if l.expiredDevice(credential, r.Actor) {
			return nil, Mutation{}, ErrArchiveJoinExpired
		}
		if !l.activeDevice(credential, r.Actor) {
			return nil, Mutation{}, ErrArchiveDenied
		}
	}
	if r.Command == "register" {
		if err = s.register(tx, l, s.credential(ctx), issuer, r, now); err != nil {
			return nil, Mutation{}, err
		}
	}
	var holds, joining bool
	if err = tx.QueryRow("SELECT EXISTS(SELECT 1 FROM archive_holds WHERE namespace=?), EXISTS(SELECT 1 FROM archive_holds WHERE namespace=? AND object='join')", s.control(), s.control()).Scan(&holds, &joining); err != nil {
		return nil, Mutation{}, err
	}
	blocked := joining || !l.settled(nil)
	var result any = struct{}{}
	var mutation Mutation
	switch {
	case r.Command == "read" || r.Command == "register" || r.Command == "check":
		view := l.Head
		view.ArchiveScope = r.Scope
		view.Objects = true
		view.Blocked = blocked
		if view.Task != nil && view.Task.ArchiveScope != r.Scope {
			view.Task = nil
			view.Blocked = true
		}
		result = view
		if r.Command == "check" {
			if r.Cursor == "" {
				return nil, Mutation{}, ErrCursor
			}
			batch, err := i.changes(ctx, tx, ns, r.Cursor, 256)
			if err != nil {
				return nil, Mutation{}, err
			}
			result = map[string]any{"active": true, "head": view, "batch": batch}
		}
	case !l.member(issuer):
		err = ErrArchiveDenied
	case r.Command == "ack":
		err = s.ack(ctx, tx, l, issuer, r)
		result = map[string]bool{"accepted": true}
	case r.Command == "stage":
		err = s.stage(tx, l, issuer, r)
	case r.Command == "collect":
		if !s.collect {
			err = ErrArchiveDenied
			break
		}
		if holds || blocked {
			err = ErrArchiveInvalid
			break
		}
		result, mutation, err = i.collectArchive(ctx, tx, s, l, r)
	case blocked:
		err = ErrArchiveInvalid
	case r.Command == "claim":
		err = s.claim(tx, l, issuer, r.Task)
	case r.Command == "commit":
		err = s.commit(ctx, tx, l, issuer, r, i.Now().UnixMilli())
	default:
		err = ErrArchiveInvalid
	}
	if err != nil {
		return nil, Mutation{}, err
	}
	if err = tx.Commit(); err != nil {
		return nil, Mutation{}, err
	}
	mutation.ArchiveCommitted = r.Command == "commit"
	return result, mutation, nil
}
