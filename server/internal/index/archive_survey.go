package index

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/taunote/tau-sync-server/internal/config"
)

type archiveEnrollment struct {
	Digest     string
	Credential string
}

type archiveRoster struct {
	reports   map[string]archivePeer
	witnesses map[string]archivePeer
	retired   map[string]bool
}

var schemaPath = regexp.MustCompile(`^([1-9][0-9]*)/([a-f0-9]{64})\.json$`)

// A device's local profile history can legitimately skip another device's
// intermediate version. Admit it only with the original, matching descriptor.
func (s *archiveStore) discoverProfiles(tx *sql.Tx, get func(string) ([]byte, error), a *config.Archive, l *archiveLedger) (config.ArchiveScope, error) {
	origin := a.Scope
	if a.DataScope != nil {
		origin.Profile = a.DataScope.Profile
		origin.SchemaRevision = a.DataScope.SchemaRevision
	}
	l.Profiles = map[string]int{a.Scope.Profile: a.Scope.SchemaRevision}
	if a.SchemaHistory != "" {
		l.History = a.SchemaHistory
		if err := s.history(get, l, origin); err != nil {
			return origin, err
		}
	}
	prefix := s.root + "schema/epoch-" + strconv.Itoa(a.Scope.ProtocolEpoch) + "/"
	err := s.keys(tx, prefix, func(key string) error {
		match := schemaPath.FindStringSubmatch(strings.TrimPrefix(key, prefix))
		if match == nil {
			return ErrArchiveInvalid
		}
		n, err := strconv.Atoi(match[1])
		if err != nil {
			return ErrArchiveInvalid
		}
		if n == l.Profiles[match[2]] {
			return nil
		}
		if n <= origin.SchemaRevision || n >= a.Scope.SchemaRevision || a.DataScope == nil || a.SchemaHistory == "" {
			return ErrArchiveInvalid
		}
		a.AdditionalProfiles = append(a.AdditionalProfiles, config.ArchiveDataScope{SchemaRevision: n, Profile: match[2]})
		return nil
	})
	if err != nil {
		return origin, err
	}
	if len(a.AdditionalProfiles) > 0 {
		if err = s.addProfiles(get, l, *a); err != nil {
			return origin, err
		}
	}
	return origin, nil
}

// Derive the roster from persisted declarations. The caller's device list
// may postpone this scan, but must never grant permission to omit a peer.
func (s *archiveStore) roster(tx *sql.Tx, get func(string) ([]byte, error), l *archiveLedger, enrolled map[string]archiveEnrollment) (*archiveRoster, error) {
	r := &archiveRoster{reports: map[string]archivePeer{}, witnesses: map[string]archivePeer{}, retired: map[string]bool{}}
	seen := map[string]bool{}
	latest := map[string]int64{}
	digests := map[string]string{}
	authors := map[string]bool{}
	outgoing := map[string][]string{}
	// Losing an already enrolled issuer's old watermark is not a retirement.
	for actor := range enrolled {
		authors[actor] = true
	}
	err := s.keys(tx, s.root+"peers/", func(path string) error {
		raw, err := get(path)
		if err != nil {
			return err
		}
		p, n, err := s.peer(l.Head.ArchiveScope, path, raw, l.Profiles)
		if err != nil {
			return err
		}
		id := p.Issuer + "#" + p.Sequence
		if seen[id] {
			return ErrArchiveInvalid
		}
		seen[id] = true
		authors[p.Issuer] = true
		if p.Kind == "retirement" {
			r.retired[p.Actor] = true
			outgoing[p.Issuer] = append(outgoing[p.Issuer], p.Actor)
			return nil
		}
		for actor := range *p.Applied {
			authors[actor] = true
		}
		if p.Rollup != "" && *p.Settled {
			r.witnesses[p.Rollup] = p
		}
		if n > latest[p.Actor] {
			latest[p.Actor] = n
			digests[p.Actor] = archiveHash(raw)
			r.reports[p.Actor] = p
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Match confirmedRetirements: a cycle cannot establish its own authority.
	// Forked statements were already rejected while reading the declarations.
	var issuers []string
	for actor := range r.reports {
		if !r.retired[actor] {
			issuers = append(issuers, actor)
		}
	}
	confirmed := map[string]bool{}
	for len(issuers) > 0 {
		issuer := issuers[0]
		issuers = issuers[1:]
		for _, actor := range outgoing[issuer] {
			if confirmed[actor] {
				continue
			}
			confirmed[actor] = true
			if _, ok := r.reports[actor]; ok {
				issuers = append(issuers, actor)
			}
		}
	}
	if len(confirmed) != len(r.retired) {
		return nil, ErrArchiveInvalid
	}
	assigned := map[string]bool{}
	for actor := range authors {
		if r.retired[actor] {
			continue
		}
		p, ok := r.reports[actor]
		signed := enrolled[actor]
		if !ok || !*p.Settled || p.Profile != l.Head.Profile || p.SchemaRevision != l.Head.SchemaRevision ||
			signed.Digest != digests[actor] || !archiveDigest.MatchString(signed.Credential) || assigned[signed.Credential] {
			return nil, ErrArchiveInvalid
		}
		assigned[signed.Credential] = true
		l.Head.Members = append(l.Head.Members, actor)
	}
	if len(l.Head.Members) == 0 {
		return nil, ErrArchiveInvalid
	}
	slices.Sort(l.Head.Members)
	return r, nil
}

type archiveRepair struct {
	Repair bool   `json:"repair,omitempty"`
	Rollup string `json:"rollup,omitempty"`
}

// Only a missing content-addressed dependency can trigger repair. A corrupt
// file, a different checkpoint or a fork always keeps the ordinary sync path.
func (s *archiveStore) survey(ctx context.Context, tx *sql.Tx, a *config.Archive, enrolled map[string]archiveEnrollment) (archiveRepair, error) {
	get := s.reader(ctx, tx)
	l := &archiveLedger{Head: archiveHead{archiveParent: archiveParent{ArchiveScope: a.Scope}}}
	origin, err := s.discoverProfiles(tx, get, a, l)
	if err != nil {
		return archiveRepair{}, err
	}
	r, err := s.roster(tx, get, l, enrolled)
	if err != nil {
		return archiveRepair{}, err
	}
	a.Members = l.Head.Members
	prefix := s.data + "checkpoints/" + strconv.Itoa(origin.SchemaRevision) + "/" + origin.Profile + "/"
	manifest, err := get(prefix + "checkpoint.json")
	if err != nil {
		return archiveRepair{}, err
	}
	repair := false
	tracked := func(name string) ([]byte, error) {
		b, err := get(name)
		if errors.Is(err, sql.ErrNoRows) {
			repair = true
		}
		return b, err
	}
	if !s.validCheckpoint(manifest, origin, prefix, tracked) && !repair {
		return archiveRepair{}, ErrArchiveInvalid
	}
	older, err := s.approvedRollup(tx, get, l, r, origin)
	if err != nil {
		return archiveRepair{}, err
	}
	missingIDs := map[string]bool{}
	if older != nil {
		if err = s.compareOriginals(tx, get, l, older, missingIDs, &repair); err != nil {
			return archiveRepair{}, err
		}
	}
	// Missing parts can otherwise mask a writer whose first watermark has
	// not reached the server. The final import performs this check on intact roots.
	if repair {
		seen := map[string]bool{}
		err = s.keys(tx, s.data+"events/", func(key string) error {
			b, err := get(key)
			if err != nil {
				return err
			}
			e, _, _, err := s.event(l, key, b, nil)
			if err != nil || seen[e.ID] || missingIDs[e.ID] || !l.member(e.Actor) && !r.retired[e.Actor] {
				return ErrArchiveInvalid
			}
			seen[e.ID] = true
			return nil
		})
		if err != nil {
			return archiveRepair{}, err
		}
	}
	result := archiveRepair{Repair: repair}
	if repair && older != nil {
		result.Rollup = older.ID
	}
	return result, nil
}

type priorRollup struct {
	ID                string `json:"-"`
	Format            string `json:"format"`
	Version           int    `json:"version"`
	ProtocolEpoch     int    `json:"protocolEpoch"`
	SchemaRevision    int    `json:"schemaRevision"`
	Source            string `json:"source"`
	Epoch             string `json:"epoch"`
	Original, Current struct {
		ID, Profile, Epoch, Source string
		Protocol                   int
	}
	Covered archiveVector `json:"covered"`
	Parts   []struct {
		Kind     string
		Hash     string
		Items    int
		Bytes    int
		RawBytes int
	}
}

// An old coverage receipt names the accepted manifest indirectly. The
// optional flat frame index is never evidence for an event's original bytes.
func (s *archiveStore) approvedRollup(tx *sql.Tx, get func(string) ([]byte, error), l *archiveLedger, r *archiveRoster, origin config.ArchiveScope) (*priorRollup, error) {
	prefix := s.data + "rollups/manifests/"
	var selected *priorRollup
	err := s.keys(tx, prefix, func(key string) error {
		id := strings.TrimSuffix(strings.TrimPrefix(key, prefix), ".json")
		if !archiveDigest.MatchString(id) || key != prefix+id+".json" {
			return ErrArchiveInvalid
		}
		witness, ok := r.witnesses[id]
		if !ok {
			witness, ok = r.witnesses[archiveHash([]byte("tau-rollup-coverage-v1\n"+id))]
		}
		if !ok {
			return nil
		}
		raw, err := get(key)
		if err != nil {
			return err
		}
		var m priorRollup
		if archiveHash(raw) != id || len(raw) > 4<<20 || json.Unmarshal(raw, &m) != nil || m.Format != "tau-replica-rollup" || m.Version != 1 ||
			m.Source != origin.Source || m.Epoch != origin.Epoch || m.ProtocolEpoch != origin.ProtocolEpoch || m.Original.Protocol != 1 || m.Current.Protocol != 1 ||
			m.Original.Source != m.Source || m.Current.Source != m.Source || m.Original.Epoch != m.Epoch || m.Current.Epoch != m.Epoch ||
			m.Original.ID != origin.Checkpoint || m.Current.ID != origin.Checkpoint || m.Original.Profile != origin.Profile ||
			m.Current.Profile != witness.Profile || m.SchemaRevision < 1 || m.SchemaRevision > witness.SchemaRevision ||
			!m.Covered.valid() || !witness.Applied.covers(m.Covered) {
			return ErrArchiveInvalid
		}
		for actor := range m.Covered {
			if !l.member(actor) && !r.retired[actor] {
				return ErrArchiveInvalid
			}
		}
		for _, actor := range l.Head.Members {
			if !r.reports[actor].Applied.covers(m.Covered) {
				return nil
			}
		}
		if selected == nil || m.Covered.covers(selected.Covered) {
			m.ID = id
			selected = &m
		} else if !selected.Covered.covers(m.Covered) {
			return ErrArchiveInvalid
		}
		return nil
	})
	return selected, err
}

func (s *archiveStore) compareOriginals(tx *sql.Tx, get func(string) ([]byte, error), l *archiveLedger, m *priorRollup, missingIDs map[string]bool, repair *bool) error {
	count := map[string]int64{}
	seen := map[string]bool{}
	for _, p := range m.Parts {
		if p.Kind != "frames" {
			continue
		}
		if !archiveDigest.MatchString(p.Hash) || p.Items < 1 || p.Items > 1000 || p.RawBytes < 1 || p.RawBytes > 65<<20 || p.Bytes < 1 || p.Bytes > 128<<20 {
			return ErrArchiveInvalid
		}
		compressed, err := get(s.data + "rollups/parts/" + p.Hash + ".bin")
		if err != nil || len(compressed) != p.Bytes || archiveHash(compressed) != p.Hash {
			return ErrArchiveInvalid
		}
		raw, err := closureInflate(compressed, p.RawBytes)
		if err != nil {
			return err
		}
		page := closureBytes(raw)
		if page.uint() != p.Items {
			return ErrArchiveInvalid
		}
		for range p.Items {
			b := page.take(page.uint())
			if len(b) == 0 || len(b) > 16<<20 {
				return ErrArchiveInvalid
			}
			digest := archiveHash(b)
			key := s.data + "events/" + digest + ".bin"
			e, n, _, err := s.event(l, key, b, nil)
			if err != nil || seen[e.ID] || n > m.Covered.sequence(e.Actor) {
				return ErrArchiveInvalid
			}
			missing := false
			read := func(name string) ([]byte, error) {
				raw, err := get(name)
				if errors.Is(err, sql.ErrNoRows) {
					missing = true
				}
				return raw, err
			}
			if err := verifyEventFields(s.root, l.Head.ProtocolEpoch, b, read, nil); err != nil {
				if !missing {
					return err
				}
				*repair = true
			}
			seen[e.ID] = true
			count[e.Actor]++
			var present bool
			if err = tx.QueryRow("SELECT EXISTS(SELECT 1 FROM objects WHERE namespace=? AND key=? AND hash=?)", s.namespace, key, digest).Scan(&present); err != nil {
				return err
			}
			if !present {
				missingIDs[e.ID] = true
				*repair = true
			}
		}
		if len(page) != 0 {
			return ErrArchiveInvalid
		}
	}
	for actor := range m.Covered {
		if count[actor] != m.Covered.sequence(actor) {
			return ErrArchiveInvalid
		}
	}
	return nil
}
