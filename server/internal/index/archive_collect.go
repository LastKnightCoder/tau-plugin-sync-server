package index

import (
	"context"
	"database/sql"
	"maps"
	"strings"
)

// Never use a client-provided deletion list. The snapshot, its immutable files,
// outstanding event references, and the deletion transaction share one index view.
func (s *archiveStore) objects(tx *sql.Tx, visit func(string) error) error {
	if s.automatic {
		return s.keys(tx, s.root, visit)
	}
	return s.keys(tx, "", visit)
}

// Prefixes come only from checked library paths. Bound the scan to this root
// even when many unrelated libraries share the same physical namespace.
func (s *archiveStore) keys(tx *sql.Tx, prefix string, visit func(string) error) error {
	after := ""
	for {
		rows, err := tx.Query("SELECT key FROM objects WHERE namespace=? AND key GLOB ? AND key>? ORDER BY key LIMIT 512", s.namespace, prefix+"*", after)
		if err != nil {
			return err
		}
		var names []string
		for rows.Next() {
			var name string
			if err = rows.Scan(&name); err != nil {
				rows.Close()
				return err
			}
			names = append(names, name)
		}
		if err = rows.Close(); err != nil {
			return err
		}
		if err = rows.Err(); err != nil {
			return err
		}
		for _, name := range names {
			if err = visit(name); err != nil {
				return err
			}
			after = name
		}
		if len(names) < 512 {
			return nil
		}
	}
}

func (i *SQLiteIndex) collectArchive(ctx context.Context, tx *sql.Tx, s *archiveStore, l *archiveLedger, r archiveRequest) (any, Mutation, error) {
	h := l.Head
	if h.Task != nil || h.Committed == nil || h.Parent != r.Root || h.Revision != r.Revision || h.Target != r.Target {
		return nil, Mutation{}, ErrArchiveInvalid
	}
	stats := map[string]int64{"deleted": 0, "bytes": 0}
	if h.Reclaimed {
		return stats, Mutation{}, nil
	}
	get := s.reader(ctx, tx)
	if l.History != "" {
		history, err := get(s.root + "schema-history/" + l.History + ".json")
		if err != nil || archiveHash(history) != l.History {
			return nil, Mutation{}, ErrArchiveInvalid
		}
	}
	for name, hash := range l.Witnesses {
		raw, err := get(name)
		if err != nil || archiveHash(raw) != hash {
			return nil, Mutation{}, ErrArchiveInvalid
		}
	}
	task, err := archiveCanonical(h.Committed.Task)
	if err != nil {
		return nil, Mutation{}, err
	}
	covered := map[string]bool{}
	live, err := verifyArchiveClosure(s.root, task, h.Parent, get, func(hash string) error { covered[hash] = true; return nil })
	if err != nil {
		return nil, Mutation{}, ErrArchiveInvalid
	}
	var drop, fields []string
	var tail int
	current := map[string]int64{}
	highest := map[string]int64{}
	seen := map[string]bool{}
	err = s.objects(tx, func(name string) error {
		if live[name] {
			return nil
		}
		path, ok := strings.CutPrefix(name, s.root)
		if !ok {
			return ErrArchiveInvalid
		}
		data := strings.TrimPrefix(name, s.data)
		switch {
		case strings.HasPrefix(data, "events/"):
			b, err := get(name)
			if err != nil {
				return err
			}
			e, n, clock, err := s.event(l, name, b, nil)
			if err != nil {
				return err
			}
			digest := archiveHash(b)
			if n <= h.Covered.sequence(e.Actor) {
				if !covered[digest] {
					return ErrArchiveInvalid
				}
				drop = append(drop, name)
			} else {
				var hash string
				if tx.QueryRow("SELECT digest FROM archive_tail WHERE namespace=? AND actor=? AND sequence=? AND clock=?", s.control(), e.Actor, n, clock).Scan(&hash) != nil || hash != digest {
					return ErrArchiveInvalid
				}
				if verifyEventFields(s.root, h.ProtocolEpoch, b, get, live) != nil {
					return ErrArchiveInvalid
				}
				tail++
			}
		case strings.HasPrefix(path, "peers/"):
			b, err := get(name)
			if err != nil {
				return err
			}
			p, n, err := s.peer(h.ArchiveScope, name, b, l)
			if err != nil {
				return err
			}
			identity := p.Issuer + "#" + p.Sequence
			if seen[identity] {
				return ErrArchiveInvalid
			}
			seen[identity] = true
			if p.Kind == "retirement" {
				return nil
			}
			last, ok := l.Reports[p.Issuer]
			if !ok || n > last.Sequence || !last.Applied.covers(*p.Applied) {
				return ErrArchiveInvalid
			}
			highest[p.Issuer] = max(highest[p.Issuer], n)
			if archiveHash(b) == last.Watermark {
				if *p.Settled != last.Settled || !maps.Equal(*p.Applied, last.Applied) {
					return ErrArchiveInvalid
				}
				current[p.Issuer] = n
			} else if last.Settled {
				// A retired device cannot replace an unsettled watermark after removal.
				drop = append(drop, name)
			}
		case archiveObject.MatchString(path) || oldObjects.MatchString(data):
			drop = append(drop, name)
		case fieldObject.MatchString(data):
			fields = append(fields, name)
		}
		return nil
	})
	if err != nil {
		return nil, Mutation{}, err
	}
	if !maps.Equal(current, highest) {
		return nil, Mutation{}, ErrArchiveInvalid
	}
	for _, actor := range h.Members {
		if current[actor] == 0 || !l.Reports[actor].Settled {
			return nil, Mutation{}, ErrArchiveInvalid
		}
	}
	var entries int
	if err = tx.QueryRow("SELECT count(*) FROM archive_tail WHERE namespace=?", s.control()).Scan(&entries); err != nil || entries != tail {
		return nil, Mutation{}, ErrArchiveInvalid
	}
	for _, name := range fields {
		if !live[name] {
			drop = append(drop, name)
		}
	}
	for _, name := range drop {
		var size int64
		if err = tx.QueryRow("SELECT size FROM objects WHERE namespace=? AND key=?", s.namespace, name).Scan(&size); err != nil {
			return nil, Mutation{}, err
		}
		stats["bytes"] += size
	}
	mutation, err := i.deleteObjects(ctx, tx, s.namespace, drop)
	if err != nil {
		return nil, Mutation{}, err
	}
	stats["deleted"] = int64(len(drop))
	l.Head.Reclaimed = true
	return stats, mutation, s.save(tx, l)
}
