package index

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	"github.com/taunote/tau-sync-server/internal/config"
)

// Import only an administratively sealed namespace. No imported watermark by
// itself proves that its issuer is using the new publication rules.
func (s *archiveStore) importExisting(tx *sql.Tx, l *archiveLedger, a config.Archive) error {
	ctx := context.Background()
	get := s.reader(ctx, tx)
	origin, err := s.initialFormats(get, l, a)
	if err != nil {
		return err
	}
	if len(a.AdditionalProfiles) > 0 {
		if err := s.addProfiles(get, l, a); err != nil {
			return err
		}
	}
	checkpoint := s.data + "checkpoints/" + strconv.Itoa(origin.SchemaRevision) + "/" + origin.Profile + "/checkpoint.json"
	b, err := get(checkpoint)
	if err != nil || !s.validCheckpoint(b, origin, strings.TrimSuffix(checkpoint, "checkpoint.json"), get) {
		return ErrArchiveInvalid
	}
	l.Pending = map[string]bool{}
	for _, actor := range a.Members {
		if a.Tokens[actor] == "" {
			return ErrArchiveInvalid
		}
		l.Pending[actor] = true
	}
	type declaration struct {
		peer     archivePeer
		sequence int64
		digest   string
	}
	statements := map[string][]declaration{}
	authors := map[string]bool{}
	err = s.objects(tx, func(key string) error {
		path, ok := strings.CutPrefix(key, s.root)
		if !ok || strings.HasPrefix(path, "archive-v1/") {
			return ErrArchiveInvalid
		}
		data := strings.TrimPrefix(key, s.data)
		switch {
		case strings.HasPrefix(path, "peers/"):
			b, err := get(key)
			if err != nil {
				return err
			}
			p, n, err := s.peer(a.Scope, key, b, l)
			if err != nil {
				return err
			}
			statements[p.Issuer] = append(statements[p.Issuer], declaration{p, n, archiveHash(b)})
			if p.Kind == "retirement" {
				l.Retired[p.Actor] = true
			}
			authors[p.Issuer] = true
		case strings.HasPrefix(data, "events/"):
			b, err := get(key)
			if err != nil {
				return err
			}
			e, n, stamp, err := s.event(l, key, b, nil)
			if err != nil || verifyEventFields(s.root, a.Scope.ProtocolEpoch, b, get, nil) != nil {
				return ErrArchiveInvalid
			}
			authors[e.Actor] = true
			if _, err = tx.Exec("INSERT INTO archive_tail VALUES(?,?,?,?,?)", s.control(), e.Actor, n, stamp, archiveHash(b)); err != nil {
				return ErrArchiveInvalid
			}
		case strings.HasPrefix(path, "data/"):
			if !fieldObject.MatchString(data) && !oldObjects.MatchString(data) {
				return ErrArchiveInvalid
			}
			if strings.HasSuffix(data, "/checkpoint.json") && key != checkpoint {
				return ErrArchiveInvalid
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	highest := archiveVector{}
	rows, err := tx.Query("SELECT actor,count(*),max(sequence) FROM archive_tail WHERE namespace=? GROUP BY actor", s.control())
	if err != nil {
		return err
	}
	for rows.Next() {
		var actor string
		var count, last int64
		if rows.Scan(&actor, &count, &last) != nil || count != last {
			rows.Close()
			return ErrArchiveInvalid
		}
		highest[actor] = strconv.FormatInt(last, 10)
	}
	if err = rows.Close(); err != nil {
		return err
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for actor := range authors {
		if !l.member(actor) && !l.Retired[actor] {
			return ErrArchiveInvalid
		}
	}
	for _, actor := range a.Members {
		if l.Retired[actor] {
			return ErrArchiveInvalid
		}
	}
	for actor, list := range statements {
		slices.SortFunc(list, func(a, b declaration) int { return int(a.sequence - b.sequence) })
		report := archiveReport{}
		for _, item := range list {
			if item.sequence <= report.Sequence {
				return ErrArchiveInvalid
			}
			report.Sequence = item.sequence
			if item.peer.Kind != "watermark" {
				continue
			}
			applied := *item.peer.Applied
			if !applied.covers(report.Applied) || !highest.covers(applied) {
				return ErrArchiveInvalid
			}
			report.Applied = applied
			report.Settled = *item.peer.Settled
			report.Watermark = item.digest
			report.Format = item.peer.format()
			if report.Settled {
				for author := range applied {
					if n := applied.sequence(author); n > 0 {
						var stamp int64
						if tx.QueryRow("SELECT clock FROM archive_tail WHERE namespace=? AND actor=? AND sequence=?", s.control(), author, n).Scan(&stamp) != nil {
							return ErrArchiveInvalid
						}
						report.Clock = max(report.Clock, stamp)
					}
				}
			}
		}
		l.Reports[actor] = report
	}
	return nil
}

func (s *archiveStore) validCheckpoint(raw []byte, scope config.ArchiveScope, prefix string, get func(string) ([]byte, error)) bool {
	var manifest struct {
		Format string `json:"format"`
		Header struct {
			Protocol int               `json:"protocol"`
			Source   string            `json:"source"`
			Epoch    string            `json:"epoch"`
			ID       string            `json:"id"`
			Profile  string            `json:"profile"`
			Rows     []json.RawMessage `json:"rows"`
		} `json:"header"`
		RowCount   *int64   `json:"rowCount"`
		FieldRoots []string `json:"fieldRoots"`
		Parts      []struct {
			Hash     string `json:"hash"`
			Rows     int    `json:"rows"`
			Bytes    int    `json:"bytes"`
			RawBytes int    `json:"rawBytes"`
		} `json:"parts"`
	}
	if len(raw) > 4<<20 || archiveDecode(raw, &manifest) != nil || manifest.Format != "checkpoint-pages-zlib-v1" || manifest.Parts == nil || manifest.RowCount == nil {
		return false
	}
	h := manifest.Header
	if h.Protocol != 1 || h.ID != scope.Checkpoint || h.Source != scope.Source || h.Epoch != scope.Epoch || h.Profile != scope.Profile || h.Rows == nil || len(h.Rows) != 0 {
		return false
	}
	reader := closureReader{prefix: s.data + "fields/", get: get, fields: map[string]int{}}
	seen := map[string]bool{}
	var count int64
	for _, part := range manifest.Parts {
		if !archiveDigest.MatchString(part.Hash) || seen[part.Hash] || part.Rows < 1 || part.Rows > 1000 || part.Bytes < 1 || part.Bytes > part.RawBytes || part.RawBytes > 16<<20 {
			return false
		}
		seen[part.Hash] = true
		b, err := get(prefix + "checkpoint-parts/" + part.Hash + ".bin")
		if err != nil || len(b) != part.Bytes || archiveHash(b) != part.Hash {
			return false
		}
		if part.Bytes != part.RawBytes {
			b, err = closureInflate(b, part.RawBytes)
			if err != nil {
				return false
			}
		}
		var rows []json.RawMessage
		if json.Unmarshal(b, &rows) != nil || len(rows) != part.Rows {
			return false
		}
		for _, row := range rows {
			if _, err := closureAddress(row); err != nil || reader.references(row, true, false) != nil {
				return false
			}
		}
		count += int64(len(rows))
	}
	if count != *manifest.RowCount || len(reader.fields) != len(manifest.FieldRoots) {
		return false
	}
	for i, root := range manifest.FieldRoots {
		if reader.fields[root] == 0 || i > 0 && root <= manifest.FieldRoots[i-1] {
			return false
		}
	}
	return true
}

func (s *archiveStore) ack(ctx context.Context, tx *sql.Tx, l *archiveLedger, actor string, r archiveRequest) error {
	last := l.Reports[actor]
	if r.Actor != actor || r.Digest != last.Watermark || !archiveDigest.MatchString(r.Digest) {
		return ErrArchiveDenied
	}
	key := s.root + "peers/" + archiveHash([]byte(actor)) + "/" + r.Digest + ".json"
	b, err := s.reader(ctx, tx)(key)
	if err != nil {
		return err
	}
	p, _, err := s.peer(l.Head.ArchiveScope, key, b, l)
	if err != nil || p.Kind != "watermark" || p.Actor != actor {
		return ErrArchiveInvalid
	}
	delete(l.Pending, actor)
	return s.save(tx, l)
}

func (s *archiveStore) history(get func(string) ([]byte, error), l *archiveLedger, origin config.ArchiveScope) error {
	b, err := get(s.root + "schema-history/" + l.History + ".json")
	if err != nil || len(b) > 64<<20 || archiveHash(b) != l.History {
		return ErrArchiveInvalid
	}
	var doc struct {
		Format  string `json:"format"`
		Version int    `json:"version"`
		Source  string `json:"source"`
		Epoch   string `json:"epoch"`
		Steps   []struct {
			Profile  string          `json:"profile"`
			Revision int             `json:"schemaRevision"`
			Material json.RawMessage `json:"material"`
		} `json:"steps"`
	}
	if archiveDecode(b, &doc) != nil || doc.Format != "tau-replica-schema-history" || doc.Version != 1 || doc.Epoch != origin.Epoch || doc.Source != origin.Source || len(doc.Steps) == 0 {
		return ErrArchiveInvalid
	}
	first, last := doc.Steps[0], doc.Steps[len(doc.Steps)-1]
	if first.Profile != origin.Profile || first.Revision != origin.SchemaRevision || last.Profile != l.Head.Profile || last.Revision != l.Head.SchemaRevision {
		return ErrArchiveInvalid
	}
	profiles := map[string]int{}
	prior := 0
	for _, step := range doc.Steps {
		if step.Revision <= prior || profiles[step.Profile] != 0 || !closureProfile(step.Material, step.Profile) {
			return ErrArchiveInvalid
		}
		profiles[step.Profile] = step.Revision
		prior = step.Revision
	}
	l.Profiles = profiles
	return nil
}

func (s *archiveStore) initialFormats(get func(string) ([]byte, error), l *archiveLedger, a config.Archive) (config.ArchiveScope, error) {
	origin := a.Scope
	if a.DataScope != nil {
		origin.Profile = a.DataScope.Profile
		origin.SchemaRevision = a.DataScope.SchemaRevision
	}
	if a.SchemaHistory != "" {
		l.History = a.SchemaHistory
		return origin, s.history(get, l, origin)
	}
	if origin.Profile != a.Scope.Profile || origin.SchemaRevision > a.Scope.SchemaRevision {
		return origin, ErrArchiveInvalid
	}
	l.Profiles = map[string]int{origin.Profile: origin.SchemaRevision}
	if origin.SchemaRevision != a.Scope.SchemaRevision {
		// A local-only schema revision does not add a second hash to the
		// client's history. Verify both descriptors against the same material.
		for _, scope := range []config.ArchiveScope{origin, a.Scope} {
			if err := s.importDescriptor(get, l, archiveDataScope(scope)); err != nil {
				return origin, err
			}
		}
	}
	return origin, nil
}

func (s *archiveStore) importDescriptor(get func(string) ([]byte, error), l *archiveLedger, version config.ArchiveDataScope) error {
	path := s.descriptor(version)
	raw, err := get(path)
	if err != nil {
		return err
	}
	return s.bindFormat(get, l, path, raw)
}

// Other devices may have upgraded through intermediate versions which the
// primary history skipped. Only admit evidence for the original data scope.
func (s *archiveStore) addProfiles(get func(string) ([]byte, error), l *archiveLedger, a config.Archive) error {
	for _, extra := range a.AdditionalProfiles {
		if s.knownFormat(l, extra) || a.DataScope == nil || extra.SchemaRevision <= a.DataScope.SchemaRevision || extra.SchemaRevision >= a.Scope.SchemaRevision ||
			(a.SchemaHistory == "" && extra.Profile != a.Scope.Profile) {
			return ErrArchiveInvalid
		}
		if err := s.importDescriptor(get, l, extra); err != nil {
			return err
		}
	}
	return nil
}
