package index

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"regexp"
	"slices"
	"strings"

	"github.com/taunote/tau-sync-server/internal/config"
)

var archiveObject = regexp.MustCompile(`^archive-v1/(pages|directories|roots)/[a-f0-9]{64}\.bin$`)
var fieldObject = regexp.MustCompile(`^fields/(chunks|pages|roots)/[a-f0-9]{64}\.bin$`)
var oldObjects = regexp.MustCompile(`^(rollups/(manifests/[a-f0-9]{64}\.json|(parts|frame-index|indexes)/[a-f0-9]{64}\.bin)|checkpoints/[1-9][0-9]*/[a-f0-9]{64}/(checkpoint\.json|checkpoint-parts/[a-f0-9]{64}\.bin))$`)

func (s *archiveStore) protected(path string) bool {
	key, ok := strings.CutPrefix(path, s.root)
	return !ok || strings.HasPrefix(key, "archive-v1/") || strings.HasPrefix(key, "peers/") || strings.HasPrefix(key, "data/") || strings.HasPrefix(key, "schema-history/") || strings.HasPrefix(key, "schema/") || strings.HasPrefix(key, "profiles/")
}

type archivePeer struct {
	Format         string         `json:"format"`
	Version        int            `json:"version"`
	Source         string         `json:"source"`
	Epoch          string         `json:"epoch"`
	Actor          string         `json:"actor"`
	Issuer         string         `json:"issuer"`
	Kind           string         `json:"kind"`
	UpdatedAt      int64          `json:"updatedAt"`
	Sequence       string         `json:"sequence"`
	Name           string         `json:"name,omitempty"`
	ProtocolEpoch  int            `json:"protocolEpoch,omitempty"`
	SchemaRevision int            `json:"schemaRevision,omitempty"`
	Profile        string         `json:"profile,omitempty"`
	Checkpoint     string         `json:"checkpoint,omitempty"`
	Applied        *archiveVector `json:"applied,omitempty"`
	Settled        *bool          `json:"settled,omitempty"`
	Rollup         string         `json:"rollup,omitempty"`
}

func (p archivePeer) format() config.ArchiveDataScope {
	return config.ArchiveDataScope{Profile: p.Profile, SchemaRevision: p.SchemaRevision}
}

func (s *archiveStore) peer(scope config.ArchiveScope, key string, b []byte, history *archiveLedger) (archivePeer, int64, error) {
	var p archivePeer
	if len(b) > 1<<20 || archiveDecode(b, &p) != nil || p.Format != "tau-replica-peer" || p.Version != 1 || p.Source != scope.Source || p.Epoch != scope.Epoch ||
		!config.ValidActor(p.Issuer) || !config.ValidActor(p.Actor) || p.UpdatedAt < 0 || p.UpdatedAt > 9007199254740991 ||
		key != s.root+"peers/"+archiveHash([]byte(p.Actor))+"/"+archiveHash(b)+".json" {
		return p, 0, ErrArchiveInvalid
	}
	encoded, err := archiveCanonical(p)
	if err != nil || !bytes.Equal(encoded, b) {
		return p, 0, ErrArchiveInvalid
	}
	switch p.Kind {
	case "retirement":
		if p.Actor == p.Issuer || p.Settled != nil || p.Applied != nil || p.ProtocolEpoch != 0 || p.SchemaRevision != 0 || p.Profile != "" || p.Checkpoint != "" || p.Name != "" || p.Rollup != "" {
			return p, 0, ErrArchiveInvalid
		}
	case "watermark":
		if p.Actor != p.Issuer || p.Settled == nil || p.Applied == nil || !p.Applied.valid() ||
			p.ProtocolEpoch != scope.ProtocolEpoch || p.Checkpoint != scope.Checkpoint ||
			p.format() != archiveDataScope(scope) && !s.knownFormat(history, p.format()) ||
			p.Name == "" || len(p.Name) > 256 || p.Rollup != "" && !archiveDigest.MatchString(p.Rollup) {
			return p, 0, ErrArchiveInvalid
		}
	default:
		return p, 0, ErrArchiveInvalid
	}
	n, err := archiveCounter(p.Sequence, false)
	return p, n, err
}
func (s *archiveStore) report(ctx context.Context, tx *sql.Tx, l *archiveLedger, actor, key string, b []byte) error {
	p, n, err := s.peer(l.Head.ArchiveScope, key, b, l)
	format := p.format()
	if err != nil && p.Issuer == actor && p.Kind == "watermark" && archiveDigest.MatchString(p.Profile) && p.SchemaRevision > 0 && !s.knownFormat(l, format) {
		if err = s.recoverFormat(ctx, tx, l, format); err != nil {
			return err
		}
		p, n, err = s.peer(l.Head.ArchiveScope, key, b, l)
	}
	last, known := l.Reports[actor]
	if err != nil || p.Issuer != actor || n <= last.Sequence {
		return ErrArchiveInvalid
	}
	last.Sequence = n
	if p.Kind == "retirement" {
		if !known || !l.member(p.Actor) {
			return ErrArchiveDenied
		}
		if _, err = tx.Exec("DELETE FROM archive_holds WHERE namespace=? AND actor=?", s.control(), p.Actor); err != nil {
			return err
		}
		l.changeMembers(slices.DeleteFunc(l.Head.Members, func(a string) bool { return a == p.Actor }))
		delete(l.JoinExpires, p.Actor)
		l.Retired[p.Actor] = true
	} else {
		if !p.Applied.covers(last.Applied) {
			return ErrArchiveInvalid
		}
		if known && l.reportFormat(actor) != format {
			// The owner may have upgraded while its original task was offline.
			l.invalidateTask()
		}
		last.Format = format
		last.Applied = *p.Applied
		last.Watermark = archiveHash(b)
		last.Settled = *p.Settled
		if last.Settled {
			if !last.Applied.covers(l.Head.Covered) {
				return ErrArchiveInvalid
			}
			last.Clock = max(last.Clock, l.Clock)
			for author := range last.Applied {
				n := last.Applied.sequence(author)
				if n <= l.Head.Covered.sequence(author) {
					continue
				}
				var stamp int64
				err = tx.QueryRow("SELECT clock FROM archive_tail WHERE namespace=? AND actor=? AND sequence=?", s.control(), author, n).Scan(&stamp)
				if err != nil {
					return ErrArchiveInvalid
				}
				last.Clock = max(last.Clock, stamp)
			}
			if _, err = tx.Exec("DELETE FROM archive_holds WHERE namespace=? AND actor=? AND object='join'", s.control(), actor); err != nil {
				return err
			}
		}
	}
	delete(l.JoinExpires, actor)
	l.Reports[actor] = last
	return s.save(tx, l)
}

type archiveEvent struct {
	Profile  string `json:"profile"`
	ID       string `json:"id"`
	Actor    string `json:"actor"`
	Source   string `json:"source"`
	Epoch    string `json:"epoch"`
	Sequence string `json:"sequence"`
	Clock    string `json:"clock"`
}

func (s *archiveStore) event(l *archiveLedger, key string, b []byte, floor archiveVector) (archiveEvent, int64, int64, error) {
	var frame struct {
		archiveEvent
		Protocol int          `json:"protocol"`
		Kind     string       `json:"kind"`
		Event    archiveEvent `json:"event"`
		Group    struct {
			ID     string   `json:"id"`
			Events []string `json:"events"`
		} `json:"group"`
	}
	if json.Unmarshal(b, &frame) != nil || key != s.data+"events/"+archiveHash(b)+".bin" {
		return archiveEvent{}, 0, 0, ErrArchiveInvalid
	}
	e := frame.archiveEvent
	if frame.Kind != "" {
		e = frame.Event
		if frame.Kind != "publication" || frame.Protocol != 2 || frame.Group.ID == "" || !slices.Contains(frame.Group.Events, e.ID) {
			return e, 0, 0, ErrArchiveInvalid
		}
		seen := map[string]bool{}
		for _, id := range frame.Group.Events {
			seq, ok := strings.CutPrefix(id, e.Actor+"#")
			n, err := archiveCounter(seq, false)
			if !ok || err != nil || seen[id] || n <= floor.sequence(e.Actor) {
				return e, 0, 0, ErrArchiveInvalid
			}
			seen[id] = true
		}
	}
	seq, err := archiveCounter(e.Sequence, false)
	stamp, clockErr := archiveCounter(e.Clock, false)
	if err != nil || clockErr != nil || !config.ValidActor(e.Actor) || e.ID != e.Actor+"#"+e.Sequence || e.Source != l.Head.Source || e.Epoch != l.Head.Epoch || l.Profiles[e.Profile] == 0 {
		return e, 0, 0, ErrArchiveInvalid
	}
	return e, seq, stamp, nil
}
func (s *archiveStore) appendEvent(ctx context.Context, tx *sql.Tx, l *archiveLedger, issuer, key string, b []byte) error {
	floor := l.Head.Covered
	if l.Head.Task != nil {
		floor = l.Head.Task.Candidate
	}
	e, n, clock, err := s.event(l, key, b, floor)
	if err != nil && e.Actor == issuer && archiveDigest.MatchString(e.Profile) && l.Profiles[e.Profile] == 0 {
		if err = s.recoverFormat(ctx, tx, l, config.ArchiveDataScope{Profile: e.Profile}); err != nil {
			return err
		}
		e, n, clock, err = s.event(l, key, b, floor)
	}
	if err != nil || e.Actor != issuer || !l.admissible(issuer, n) || clock <= max(l.Clock, l.Reports[issuer].Clock) {
		return ErrArchiveDenied
	}
	if verifyEventFields(s.root, l.Head.ProtocolEpoch, b, s.reader(ctx, tx), nil) != nil {
		return ErrArchiveInvalid
	}
	digest := archiveHash(b)
	if _, err = tx.Exec("INSERT INTO archive_tail VALUES(?,?,?,?,?)", s.control(), issuer, n, clock, digest); err != nil {
		return ErrArchiveInvalid
	}
	_, err = tx.Exec("DELETE FROM archive_holds WHERE namespace=? AND actor=? AND object=?", s.control(), issuer, digest)
	return err
}

func (s *archiveStore) publish(ctx context.Context, tx *sql.Tx, o Object) error {
	l, actor, err := s.authorized(ctx, tx)
	if err != nil || !l.member(actor) {
		return ErrArchiveDenied
	}
	path, ok := strings.CutPrefix(o.Path, s.root)
	if !ok {
		return ErrArchiveDenied
	}
	data := strings.TrimPrefix(o.Path, s.data)
	switch {
	case strings.HasPrefix(path, "schema/"):
		return s.publishFormat(ctx, tx, l, o)
	case strings.HasPrefix(path, "archive-v1/"):
		if l.Head.Task == nil || l.Head.Task.Owner != actor || !archiveObject.MatchString(path) || !strings.HasSuffix(path, "/"+o.Hash+".bin") {
			return ErrArchiveDenied
		}
	case strings.HasPrefix(path, "peers/"):
		if o.Size > 1<<20 {
			return ErrArchiveInvalid
		}
		b, err := s.readBlob(ctx, o)
		if err != nil {
			return ErrArchiveInvalid
		}
		return s.report(ctx, tx, l, actor, o.Path, b)
	case strings.HasPrefix(data, "events/"):
		b, err := s.readBlob(ctx, o)
		if err != nil {
			return ErrArchiveInvalid
		}
		return s.appendEvent(ctx, tx, l, actor, o.Path, b)
	case strings.HasPrefix(data, "fields/"):
		if !fieldObject.MatchString(data) || !strings.HasSuffix(data, "/"+o.Hash+".bin") {
			return ErrArchiveInvalid
		}
		if l.Head.Committed != nil {
			var held bool
			if tx.QueryRow("SELECT EXISTS(SELECT 1 FROM archive_holds WHERE namespace=? AND actor=? AND object<>'join')", s.control(), actor).Scan(&held) != nil || !held {
				return ErrArchiveDenied
			}
		}
	case strings.HasPrefix(path, "data/"):
		if !oldObjects.MatchString(data) || l.Head.Committed != nil {
			return ErrArchiveDenied
		}
	}
	return nil
}
