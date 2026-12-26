package index

import (
	"context"
	"database/sql"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/taunote/tau-sync-server/internal/config"
)

func archiveDataScope(scope config.ArchiveScope) config.ArchiveDataScope {
	return config.ArchiveDataScope{Profile: scope.Profile, SchemaRevision: scope.SchemaRevision}
}

// A pairing client can resolve an older committed root before publishing its
// own descriptor. This projection never authorizes writing an unknown format.
func (l *archiveLedger) sameLibrary(scope config.ArchiveScope) bool {
	h := l.Head
	return h.Source == scope.Source && h.Epoch == scope.Epoch &&
		h.Checkpoint == scope.Checkpoint && h.ProtocolEpoch == scope.ProtocolEpoch &&
		archiveDigest.MatchString(scope.Profile) && scope.SchemaRevision > 0 && scope.SchemaRevision <= closureMaxInteger
}

func (s *archiveStore) descriptor(version config.ArchiveDataScope) string {
	return s.root + "schema/epoch-1/" + strconv.Itoa(version.SchemaRevision) + "/" + version.Profile + ".json"
}

func (s *archiveStore) knownFormat(l *archiveLedger, version config.ArchiveDataScope) bool {
	return l != nil && version.SchemaRevision > 0 && version.SchemaRevision <= closureMaxInteger &&
		l.Profiles[version.Profile] != 0 &&
		(l.Profiles[version.Profile] == version.SchemaRevision || l.Witnesses[s.descriptor(version)] != "")
}

func (l *archiveLedger) reportFormat(actor string) config.ArchiveDataScope {
	format := l.Reports[actor].Format
	if format.Profile == "" {
		// Older ledgers accepted only the initial format for live reports.
		return archiveDataScope(l.Head.ArchiveScope)
	}
	return format
}
func (l *archiveLedger) unanimous(scope config.ArchiveScope) bool {
	version := archiveDataScope(scope)
	for _, id := range l.Head.Members {
		if l.reportFormat(id) != version {
			return false
		}
	}
	return true
}

func (s *archiveStore) canPublish(l *archiveLedger, task *archiveTask) bool {
	if !l.sameLibrary(task.ArchiveScope) || !s.knownFormat(l, archiveDataScope(task.ArchiveScope)) ||
		!l.unanimous(task.ArchiveScope) {
		return false
	}
	floor := l.Head.ArchiveScope
	if current := l.Head.Committed; current != nil {
		if current.Task.Objects && !task.Objects {
			return false
		}
		floor = current.Task.ArchiveScope
	}
	if !task.Objects && task.ArchiveScope != l.Head.ArchiveScope {
		return false
	}
	return task.SchemaRevision > floor.SchemaRevision || task.ArchiveScope == floor
}

// Check only the envelope and immutable bytes. Clients interpret the opaque
// fingerprint and validate whether a schema change preserves business data.
func (s *archiveStore) publishFormat(ctx context.Context, tx *sql.Tx, l *archiveLedger, o Object) error {
	if o.Size > 64<<10 {
		return ErrArchiveInvalid
	}
	raw, err := s.readBlob(ctx, o)
	if err != nil {
		return err
	}
	if err := s.bindFormat(s.reader(ctx, tx), l, o.Path, raw); err != nil {
		return err
	}
	return s.save(tx, l)
}

func (s *archiveStore) bindFormat(get func(string) ([]byte, error), l *archiveLedger, path string, raw []byte) error {
	var descriptor struct {
		Protocol      int `json:"protocol"`
		ProtocolEpoch int `json:"protocolEpoch"`
		config.ArchiveDataScope
		Origin *config.ArchiveDataScope `json:"dataScope,omitempty"`
	}
	if len(raw) > 64<<10 || !closureCanonical(raw, &descriptor) || descriptor.Protocol != 1 || descriptor.ProtocolEpoch != l.Head.ProtocolEpoch ||
		!archiveDigest.MatchString(descriptor.Profile) || descriptor.SchemaRevision < 1 ||
		descriptor.SchemaRevision > closureMaxInteger || s.descriptor(descriptor.ArchiveDataScope) != path {
		return ErrArchiveInvalid
	}
	origin := archiveDataScope(l.Head.ArchiveScope)
	for hash, revision := range l.Profiles {
		if revision == descriptor.SchemaRevision && hash != descriptor.Profile {
			return ErrArchiveInvalid
		}
		if revision < origin.SchemaRevision {
			origin = config.ArchiveDataScope{Profile: hash, SchemaRevision: revision}
		}
	}
	prefix := strings.TrimSuffix(path, descriptor.Profile+".json")
	for key := range l.Witnesses {
		if strings.HasPrefix(key, prefix) && key != path {
			return ErrArchiveInvalid
		}
	}
	if descriptor.ArchiveDataScope == origin {
		if descriptor.Origin != nil {
			return ErrArchiveInvalid
		}
	} else if descriptor.Origin == nil || *descriptor.Origin != origin || descriptor.SchemaRevision < origin.SchemaRevision {
		return ErrArchiveInvalid
	}
	key := s.root + "profiles/" + descriptor.Profile + ".bin"
	material, err := get(key)
	var envelope struct {
		Fingerprint json.RawMessage `json:"fingerprint"`
	}
	if err != nil || len(material) > 64<<20 || json.Unmarshal(material, &envelope) != nil ||
		len(envelope.Fingerprint) == 0 || envelope.Fingerprint[0] != '{' || archiveHash(envelope.Fingerprint) != descriptor.Profile {
		return ErrArchiveInvalid
	}
	if l.Profiles[descriptor.Profile] == 0 {
		l.Profiles[descriptor.Profile] = descriptor.SchemaRevision
	}
	if l.Witnesses == nil {
		l.Witnesses = map[string]string{}
	}
	l.Witnesses[path] = archiveHash(raw)
	l.Witnesses[key] = archiveHash(material)
	return nil
}

// Before an upgrade the service could store a descriptor without registering
// it. An old offline frame can also use a version skipped by the current writer.
func (s *archiveStore) recoverFormat(ctx context.Context, tx *sql.Tx, l *archiveLedger, format config.ArchiveDataScope) error {
	if s.knownFormat(l, format) {
		return nil
	}
	path := s.descriptor(format)
	if format.SchemaRevision == 0 {
		path = s.root + "schema/epoch-1/*/" + format.Profile + ".json"
	}
	var file Object
	err := tx.QueryRowContext(ctx, "SELECT key,blob,size,hash FROM objects WHERE namespace=? AND key GLOB ? ORDER BY key LIMIT 1", s.namespace, path).Scan(&file.Path, &file.Blob, &file.Size, &file.Hash)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	return s.publishFormat(ctx, tx, l, file)
}
