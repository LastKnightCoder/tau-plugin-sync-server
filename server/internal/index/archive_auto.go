package index

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/taunote/tau-sync-server/internal/config"
)

type automaticKey struct{}

// The ordinary bearer has already authenticated the namespace. The independent
// device credential is scoped to one actor and target, never a replacement bearer.
func WithAutomatic(ctx context.Context, device string) context.Context {
	digest := ""
	if archiveDigest.MatchString(device) {
		digest = archiveHash([]byte(device))
	}
	return context.WithValue(ctx, automaticKey{}, digest)
}
func automaticCredential(ctx context.Context) string {
	digest, _ := ctx.Value(automaticKey{}).(string)
	return digest
}
func (s *archiveStore) credential(ctx context.Context) string {
	if s.automatic {
		return automaticCredential(ctx)
	}
	digest, _ := ctx.Value(archiveCredential{}).(string)
	return digest
}
func archiveRootOf(key string) string {
	const prefix = "tau-replica-v1/"
	rest, ok := strings.CutPrefix(key, prefix)
	if !ok {
		return ""
	}
	id, _, ok := strings.Cut(rest, "/")
	if !ok || !archiveDigest.MatchString(id) {
		return ""
	}
	return prefix + id + "/"
}
func TrackUpload(ctx context.Context, key string) bool {
	return ArchiveProtected(ctx) || automaticCredential(ctx) != "" && archiveRootOf(key) != ""
}

// '#' is excluded from physical namespaces. Only control tables use this key.
func (s *archiveStore) control() string {
	if s.automatic {
		return s.namespace + "#" + s.root
	}
	return s.namespace
}
func (i *SQLiteIndex) automaticStore(tx *sql.Tx, ns, root string) (*archiveStore, bool, error) {
	s := &archiveStore{namespace: ns, root: root, data: root + "data/epoch-1/", automatic: true, collect: true, blobs: i.blobs}
	var active bool
	err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM archive_ledger WHERE namespace=?)", s.control()).Scan(&active)
	return s, active, err
}

// Re-check inside the actual write transaction. An ordinary transfer can have
// opened its request or finished writing its temporary file before enrollment.
func (i *SQLiteIndex) controlledWrite(ctx context.Context, tx *sql.Tx, ns, key string) (*archiveStore, error) {
	s := i.archives[ns]
	if s == nil {
		root := archiveRootOf(key)
		if root == "" || i.blobs == nil {
			return nil, nil
		}
		var active bool
		var err error
		s, active, err = i.automaticStore(tx, ns, root)
		if err != nil || !active {
			return nil, err
		}
	}
	l, actor, err := s.authorized(ctx, tx)
	if err != nil || s.refreshJoins(tx, l, i.Now()) != nil || !l.member(actor) {
		return nil, ErrArchiveDenied
	}
	return s, nil
}

type enrollmentReply struct {
	Accepted bool `json:"accepted"`
	Active   bool `json:"active"`
	archiveRepair
}

// A nil reply delegates active requests to the existing archive state machine.
func (i *SQLiteIndex) automatic(ctx context.Context, tx *sql.Tx, ns string, r archiveRequest) (*archiveStore, any, error) {
	_, capable := ctx.Value(automaticKey{}).(string)
	if !capable {
		if r.Command == "capability" {
			return nil, map[string]int{"archive": 0}, nil
		}
		return nil, nil, ErrArchiveDenied
	}
	root := r.Root
	if r.Command != "capability" && r.Command != "status" && r.Command != "joining" {
		var err error
		root, err = archiveScopeRoot(r.Scope)
		if err != nil {
			return nil, nil, err
		}
	}
	if root == "" || archiveRootOf(root) != root {
		return nil, nil, ErrArchiveInvalid
	}
	s, active, err := i.automaticStore(tx, ns, root)
	if err != nil {
		return nil, nil, err
	}
	target := i.archiveTarget(ns, root)
	if (r.Command == "enroll" || r.Command == "status" || r.Command == "joining" || r.Command == "check") && r.Target != target {
		return nil, nil, ErrArchiveDenied
	}
	if r.Command == "capability" {
		version := 0
		if active {
			version = 1
		}
		return nil, map[string]any{"archive": version, "automatic": true, "target": target, "syncCheck": 1}, nil
	}
	if r.Command == "joining" {
		// Pairing starts before the new actor can publish a watermark. A cancelled
		// attempt must not leave a permanent placeholder in the member list.
		if !active {
			if _, err = tx.Exec("INSERT INTO archive_joining(scope,expires) VALUES(?,?) ON CONFLICT(scope) DO UPDATE SET expires=max(expires,excluded.expires)", s.control(), i.Now().Add(archiveJoinLease).UnixMilli()); err != nil {
				return nil, nil, err
			}
		}
		return nil, map[string]bool{"accepted": !active}, nil
	}
	if active && r.Command == "read" {
		// A pairing session must resolve the trusted head before assigning an actor.
		return s, nil, nil
	}
	credential := automaticCredential(ctx)
	if credential == "" {
		return nil, nil, ErrArchiveDenied
	}
	if active {
		if r.Command == "status" || r.Command == "enroll" {
			l, err := s.load(ctx, tx)
			if err != nil {
				return nil, nil, err
			}
			if err = s.refreshJoins(tx, l, i.Now()); err != nil {
				return nil, nil, err
			}
			if r.Command == "status" && l.retiredDevice(credential, r.Actor) {
				return nil, map[string]bool{"active": true, "retired": true}, nil
			}
			if r.Command == "status" && l.expiredDevice(credential, r.Actor) {
				return nil, nil, ErrArchiveJoinExpired
			}
			if !l.activeDevice(credential, r.Actor) {
				return nil, nil, ErrArchiveDenied
			}
			if r.Command == "status" {
				reply := map[string]bool{"active": true}
				if _, joining := l.JoinExpires[r.Actor]; joining {
					l.JoinExpires[r.Actor] = i.Now().Add(archiveJoinLease).UnixMilli()
					if err = s.save(tx, l); err != nil {
						return nil, nil, err
					}
					reply["joining"] = true
				}
				return nil, reply, nil
			}
			if !l.sameLibrary(r.Scope) {
				return nil, nil, ErrArchiveInvalid
			}
			return nil, enrollmentReply{Accepted: true, Active: true}, nil
		}
		return s, nil, nil
	}
	if r.Command == "status" {
		return nil, map[string]bool{"active": false}, nil
	}
	if r.Command != "enroll" {
		return nil, nil, ErrArchiveDenied
	}
	reply, err := s.enroll(ctx, tx, credential, r, target, i.Now().UnixMilli())
	return nil, reply, err
}

func (l *archiveLedger) retiredDevice(credential, actor string) bool {
	issuer := l.Credentials[credential]
	return l.Retired[actor] && (issuer == "" || issuer == actor)
}

func (l *archiveLedger) activeDevice(credential, actor string) bool {
	return actor != "" && l.Credentials[credential] == actor && l.member(actor)
}

func (l *archiveLedger) expiredDevice(credential, actor string) bool {
	return actor != "" && l.Credentials[credential] == actor && !l.Retired[actor] && !l.member(actor)
}

func (s *archiveStore) enroll(ctx context.Context, tx *sql.Tx, credential string, r archiveRequest, target string, now int64) (enrollmentReply, error) {
	var reply enrollmentReply
	a := config.Archive{Scope: r.Scope, Members: r.Members, DataScope: r.DataScope, SchemaHistory: r.SchemaHistory, Tokens: map[string]string{r.Actor: credential}, ImportExisting: true}
	if !a.Valid() || !slices.Contains(r.Members, r.Actor) || !archiveDigest.MatchString(r.Digest) {
		return reply, nil
	}
	key := s.root + "peers/" + archiveHash([]byte(r.Actor)) + "/" + r.Digest + ".json"
	b, err := s.reader(ctx, tx)(key)
	if err != nil {
		return reply, nil
	}
	record, _, err := s.peer(r.Scope, key, b, nil)
	if err != nil || record.Actor != r.Actor || record.Kind != "watermark" || !*record.Settled {
		return reply, nil
	}
	// A second credential must never silently replace the first, even if the
	// first credential later returns with a newer sequence or after restart.
	_, err = tx.Exec(`INSERT INTO archive_enrollment(scope,actor,credential,digest) VALUES(?,?,?,?)
 ON CONFLICT(scope,actor) DO UPDATE SET digest=excluded.digest,
 fork=archive_enrollment.fork OR archive_enrollment.credential<>excluded.credential`, s.control(), r.Actor, credential, r.Digest)
	if err != nil {
		return reply, err
	}
	entries, err := s.enrolled(tx)
	if err != nil {
		return reply, err
	}
	if entries[r.Actor].Credential != credential {
		return reply, nil
	}
	reply.Accepted = true
	for _, actor := range r.Members {
		if entries[actor].Credential == "" {
			return reply, nil
		}
	}
	// Keep registration progress if compatibility inputs are missing or forked.
	fix, err := s.survey(ctx, tx, &a, entries)
	if err != nil {
		return reply, nil
	}
	if !slices.Contains(a.Members, r.Actor) {
		return enrollmentReply{}, nil
	}
	if fix.Repair {
		reply.archiveRepair = fix
		return reply, nil
	}
	var joining bool
	if err = tx.QueryRow("SELECT EXISTS(SELECT 1 FROM archive_joining WHERE scope=? AND expires>?)", s.control(), now).Scan(&joining); err != nil || joining {
		return reply, err
	}
	if _, err = tx.Exec("SAVEPOINT activate"); err != nil {
		return reply, err
	}
	if err = s.activate(tx, a, entries, target, now); err != nil {
		if _, rollback := tx.Exec("ROLLBACK TO activate"); rollback != nil {
			return reply, rollback
		}
		if errors.Is(err, ErrArchiveInvalid) || errors.Is(err, sql.ErrNoRows) {
			return reply, nil
		}
		return reply, err
	}
	reply.Active = true
	return reply, nil
}

func (s *archiveStore) enrolled(tx *sql.Tx) (map[string]archiveEnrollment, error) {
	rows, err := tx.Query("SELECT actor,CASE WHEN fork=0 THEN credential ELSE '' END,digest FROM archive_enrollment WHERE scope=?", s.control())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := map[string]archiveEnrollment{}
	for rows.Next() {
		var actor string
		var e archiveEnrollment
		if err = rows.Scan(&actor, &e.Credential, &e.Digest); err != nil {
			return nil, err
		}
		result[actor] = e
	}
	return result, rows.Err()
}

func (s *archiveStore) activate(tx *sql.Tx, a config.Archive, entries map[string]archiveEnrollment, target string, now int64) error {
	origin := config.ArchiveDataScope{SchemaRevision: a.Scope.SchemaRevision, Profile: a.Scope.Profile}
	if a.DataScope != nil {
		origin = *a.DataScope
	}
	key := s.data + "checkpoints/" + strconv.Itoa(origin.SchemaRevision) + "/" + origin.Profile + "/checkpoint.json"
	var since int64
	if err := tx.QueryRow("SELECT updated FROM objects WHERE namespace=? AND key=?", s.namespace, key).Scan(&since); err != nil {
		return err
	}
	l := &archiveLedger{
		Head:     archiveHead{archiveParent: archiveParent{ArchiveScope: a.Scope, Target: target, Parent: a.Scope.Checkpoint, Members: a.Members, Revision: 1, Covered: archiveVector{}}, Since: max(int64(0), min(now, since))},
		Profiles: map[string]int{a.Scope.Profile: a.Scope.SchemaRevision},
		Reports:  map[string]archiveReport{}, Credentials: map[string]string{}, Retired: map[string]bool{},
	}
	for _, actor := range a.Members {
		credential := entries[actor].Credential
		if credential == "" || l.Credentials[credential] != "" {
			return ErrArchiveInvalid
		}
		l.Credentials[credential] = actor
		a.Tokens[actor] = credential
	}
	if err := s.importExisting(tx, l, a); err != nil {
		return err
	}
	for _, actor := range a.Members {
		if !l.Reports[actor].Settled || l.Reports[actor].Watermark != entries[actor].Digest {
			return ErrArchiveInvalid
		}
	}
	l.Pending = nil
	if err := s.save(tx, l); err != nil {
		return err
	}
	if _, err := tx.Exec("DELETE FROM archive_joining WHERE scope=?", s.control()); err != nil {
		return err
	}
	_, err := tx.Exec("DELETE FROM archive_enrollment WHERE scope=?", s.control())
	return err
}
