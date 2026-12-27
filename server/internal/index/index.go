package index

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	_ "modernc.org/sqlite"
	"strconv"
	"strings"
	"time"

	"github.com/taunote/tau-sync-server/internal/config"
	"github.com/taunote/tau-sync-server/internal/store"
)

var ErrConflict = errors.New("immutable_conflict")
var ErrCursor = errors.New("invalid_cursor")

type Object struct {
	Path         string `json:"path"`
	Blob         string `json:"-"`
	Size         int64  `json:"size"`
	Hash         string `json:"hash"`
	LastModified int64  `json:"lastModified"`
}
type Change struct {
	Path string `json:"path"`
	Type string `json:"type"`
}
type Batch struct {
	Changes       []Change `json:"changes"`
	Cursor        string   `json:"cursor"`
	ResetRequired bool     `json:"resetRequired,omitempty"`
	HasMore       bool     `json:"hasMore,omitempty"`
}
type Mutation struct {
	ArchiveStaged    bool
	ArchiveCommitted bool
	Seq              int64
	Changed          bool
	Garbage          []string
}
type MetadataIndex interface {
	ConfigureArchives(map[string]config.Archive, store.BlobStore) error
	ReserveArchiveUpload(context.Context, string, string) error
	AbandonArchiveUpload(context.Context, string) error
	ArchiveAccess(context.Context, string, string) (context.Context, error)
	Archive(context.Context, string, []byte) (any, Mutation, error)
	Get(context.Context, string, string) (Object, error)
	List(context.Context, string, string, string, int) ([]Object, string, error)
	Put(context.Context, string, Object, bool) (Mutation, error)
	Delete(context.Context, string, []string) (Mutation, error)
	Changes(context.Context, string, string, int) (Batch, error)
	Prune(context.Context, time.Time) error
	Garbage(context.Context) ([]string, error)
	ForgetGarbage(context.Context, string) error
	Ready(context.Context) error
	Close() error
}
type SQLiteIndex struct {
	archives   map[string]*archiveStore
	blobs      store.BlobStore
	db         *sql.DB
	generation string
	Now        func() time.Time
}

func NewSQLiteIndex(path string) (*SQLiteIndex, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	index := &SQLiteIndex{db: db, Now: time.Now}
	if _, err = db.Exec(`PRAGMA journal_mode=WAL;PRAGMA busy_timeout=5000;PRAGMA foreign_keys=ON;
 CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS objects(namespace TEXT NOT NULL,key TEXT NOT NULL,blob TEXT NOT NULL,size INTEGER NOT NULL,hash TEXT NOT NULL,updated INTEGER NOT NULL,PRIMARY KEY(namespace,key));
 CREATE TABLE IF NOT EXISTS changes(seq INTEGER PRIMARY KEY AUTOINCREMENT,namespace TEXT NOT NULL,key TEXT NOT NULL,type TEXT NOT NULL,created INTEGER NOT NULL);
 CREATE INDEX IF NOT EXISTS changes_namespace ON changes(namespace,seq);
 CREATE TABLE IF NOT EXISTS floors(namespace TEXT PRIMARY KEY,seq INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS garbage(blob TEXT PRIMARY KEY);`); err != nil {
		db.Close()
		return nil, err
	}
	random := make([]byte, 16)
	if _, err = rand.Read(random); err != nil {
		db.Close()
		return nil, err
	}
	_, err = db.Exec("INSERT OR IGNORE INTO meta VALUES('generation',?)", hex.EncodeToString(random))
	if err == nil {
		err = db.QueryRow("SELECT value FROM meta WHERE key='generation'").Scan(&index.generation)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return index, nil
}
func (i *SQLiteIndex) Close() error                    { return i.db.Close() }
func (i *SQLiteIndex) Ready(ctx context.Context) error { return i.db.PingContext(ctx) }
func (i *SQLiteIndex) Get(ctx context.Context, namespace, key string) (Object, error) {
	object := Object{Path: key}
	err := i.db.QueryRowContext(ctx, "SELECT blob,size,hash,updated FROM objects WHERE namespace=? AND key=?", namespace, key).Scan(&object.Blob, &object.Size, &object.Hash, &object.LastModified)
	return object, err
}
func (i *SQLiteIndex) List(ctx context.Context, namespace, prefix, after string, limit int) ([]Object, string, error) {
	rows, err := i.db.QueryContext(ctx, "SELECT key,blob,size,hash,updated FROM objects WHERE namespace=? AND substr(key,1,length(?))=? AND key>? ORDER BY key LIMIT ?", namespace, prefix, prefix, after, limit+1)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	objects := []Object{}
	for rows.Next() {
		var object Object
		if err = rows.Scan(&object.Path, &object.Blob, &object.Size, &object.Hash, &object.LastModified); err != nil {
			return nil, "", err
		}
		objects = append(objects, object)
	}
	if err = rows.Err(); err != nil {
		return nil, "", err
	}
	next := ""
	if len(objects) > limit {
		objects = objects[:limit]
		next = objects[len(objects)-1].Path
	}
	return objects, next, nil
}
func (i *SQLiteIndex) Put(ctx context.Context, namespace string, object Object, immutable bool) (Mutation, error) {
	tx, err := i.db.BeginTx(ctx, nil)
	if err != nil {
		return Mutation{}, err
	}
	defer tx.Rollback()
	archive, err := i.controlledWrite(ctx, tx, namespace, object.Path)
	if err != nil {
		return Mutation{}, err
	}
	var old Object
	err = tx.QueryRowContext(ctx, "SELECT blob,hash,size FROM objects WHERE namespace=? AND key=?", namespace, object.Path).Scan(&old.Blob, &old.Hash, &old.Size)
	if err != nil && err != sql.ErrNoRows {
		return Mutation{}, err
	}
	if err == nil {
		if old.Hash == object.Hash && old.Size == object.Size {
			return Mutation{Garbage: []string{object.Blob}}, nil
		}
		if immutable || archive != nil && archive.protected(object.Path) {
			return Mutation{}, ErrConflict
		}
	}
	if TrackUpload(ctx, object.Path) {
		res, err := tx.Exec("DELETE FROM archive_uploads WHERE blob=?", object.Blob)
		if err != nil {
			return Mutation{}, err
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return Mutation{}, ErrArchiveDenied
		}
	}
	if archive != nil {
		if err := archive.publish(ctx, tx, object); err != nil {
			return Mutation{}, err
		}
	}
	now := i.Now().UnixMilli()
	if _, err = tx.ExecContext(ctx, "INSERT INTO objects VALUES(?,?,?,?,?,?) ON CONFLICT(namespace,key) DO UPDATE SET blob=excluded.blob,size=excluded.size,hash=excluded.hash,updated=excluded.updated", namespace, object.Path, object.Blob, object.Size, object.Hash, now); err != nil {
		return Mutation{}, err
	}
	entry, err := tx.ExecContext(ctx, "INSERT INTO changes(namespace,key,type,created)VALUES(?,?,'put',?)", namespace, object.Path, now)
	if err != nil {
		return Mutation{}, err
	}
	seq, err := entry.LastInsertId()
	if err != nil {
		return Mutation{}, err
	}
	garbage := []string{}
	if old.Blob != "" {
		garbage = append(garbage, old.Blob)
		if _, err = tx.ExecContext(ctx, "INSERT OR IGNORE INTO garbage VALUES(?)", old.Blob); err != nil {
			return Mutation{}, err
		}
	}
	if err = tx.Commit(); err != nil {
		return Mutation{}, err
	}
	// Only an authorized archive owner can stage files under a controlled root.
	staged := archive != nil && strings.HasPrefix(object.Path, archive.root+"archive-v1/")
	return Mutation{Seq: seq, Changed: true, Garbage: garbage, ArchiveStaged: staged}, nil
}
func (i *SQLiteIndex) Delete(ctx context.Context, namespace string, keys []string) (Mutation, error) {
	tx, err := i.db.BeginTx(ctx, nil)
	if err != nil {
		return Mutation{}, err
	}
	defer tx.Rollback()
	for _, key := range keys {
		archive, err := i.controlledWrite(ctx, tx, namespace, key)
		if err != nil {
			return Mutation{}, err
		}
		if archive != nil && archive.protected(key) {
			return Mutation{}, ErrArchiveDenied
		}
	}
	result, err := i.deleteObjects(ctx, tx, namespace, keys)
	if err != nil {
		return Mutation{}, err
	}
	if err = tx.Commit(); err != nil {
		return Mutation{}, err
	}
	return result, nil
}

func (i *SQLiteIndex) deleteObjects(ctx context.Context, tx *sql.Tx, namespace string, keys []string) (Mutation, error) {
	var err error
	result := Mutation{}
	for _, key := range keys {
		var blob string
		err = tx.QueryRowContext(ctx, "SELECT blob FROM objects WHERE namespace=? AND key=?", namespace, key).Scan(&blob)
		if err == sql.ErrNoRows {
			continue
		}
		if err != nil {
			return Mutation{}, err
		}
		if _, err = tx.ExecContext(ctx, "DELETE FROM objects WHERE namespace=? AND key=?", namespace, key); err != nil {
			return Mutation{}, err
		}
		entry, err := tx.ExecContext(ctx, "INSERT INTO changes(namespace,key,type,created)VALUES(?,?,'delete',?)", namespace, key, i.Now().UnixMilli())
		if err != nil {
			return Mutation{}, err
		}
		result.Seq, err = entry.LastInsertId()
		if err != nil {
			return Mutation{}, err
		}
		if _, err = tx.ExecContext(ctx, "INSERT OR IGNORE INTO garbage VALUES(?)", blob); err != nil {
			return Mutation{}, err
		}
		result.Changed = true
		result.Garbage = append(result.Garbage, blob)
	}
	return result, nil
}

type cursor struct {
	Generation string `json:"generation"`
	Namespace  string `json:"namespace"`
	After      string `json:"after"`
}

func (i *SQLiteIndex) encode(namespace string, after int64) string {
	value, _ := json.Marshal(cursor{i.generation, namespace, strconv.FormatInt(after, 10)})
	return base64.RawURLEncoding.EncodeToString(value)
}
func (i *SQLiteIndex) Changes(ctx context.Context, namespace, value string, limit int) (Batch, error) {
	tx, err := i.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return Batch{}, err
	}
	defer tx.Rollback()
	return i.changes(ctx, tx, namespace, value, limit)
}

func (i *SQLiteIndex) changes(ctx context.Context, tx *sql.Tx, namespace, value string, limit int) (Batch, error) {
	var err error
	var high, floor int64
	if err = tx.QueryRowContext(ctx, "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='changes'),0)").Scan(&high); err != nil {
		return Batch{}, err
	}
	result := Batch{Changes: []Change{}, Cursor: i.encode(namespace, high)}
	if value == "" {
		return result, nil
	}
	if len(value) > 4096 {
		return Batch{}, ErrCursor
	}
	bytes, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return Batch{}, ErrCursor
	}
	var previous cursor
	if json.Unmarshal(bytes, &previous) != nil || previous.Namespace != namespace {
		return Batch{}, ErrCursor
	}
	after, err := strconv.ParseInt(previous.After, 10, 64)
	if err != nil || after < 0 {
		return Batch{}, ErrCursor
	}
	if err = tx.QueryRowContext(ctx, "SELECT COALESCE((SELECT seq FROM floors WHERE namespace=?),0)", namespace).Scan(&floor); err != nil {
		return Batch{}, err
	}
	if previous.Generation != i.generation || after < floor || after > high {
		result.ResetRequired = true
		return result, nil
	}
	rows, err := tx.QueryContext(ctx, "SELECT seq,key,type FROM changes WHERE namespace=? AND seq>? AND seq<=? ORDER BY seq LIMIT ?", namespace, after, high, limit+1)
	if err != nil {
		return Batch{}, err
	}
	defer rows.Close()
	last := after
	for rows.Next() {
		var seq int64
		var change Change
		if err = rows.Scan(&seq, &change.Path, &change.Type); err != nil {
			return Batch{}, err
		}
		if len(result.Changes) == limit {
			result.HasMore = true
			break
		}
		result.Changes = append(result.Changes, change)
		last = seq
	}
	if err = rows.Err(); err != nil {
		return Batch{}, err
	}
	if result.HasMore {
		result.Cursor = i.encode(namespace, last)
	}
	return result, nil
}
func (i *SQLiteIndex) Prune(ctx context.Context, before time.Time) error {
	tx, err := i.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if i.blobs != nil {
		if _, err = tx.ExecContext(ctx, "DELETE FROM archive_joining WHERE expires<=?", i.Now().UnixMilli()); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO floors SELECT namespace,max(seq) FROM changes WHERE created<? GROUP BY namespace ON CONFLICT(namespace) DO UPDATE SET seq=max(floors.seq,excluded.seq)`, before.UnixMilli()); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM changes WHERE created<?", before.UnixMilli()); err != nil {
		return err
	}
	return tx.Commit()
}
func (i *SQLiteIndex) Garbage(ctx context.Context) ([]string, error) {
	query := "SELECT blob FROM garbage LIMIT 256"
	if i.blobs != nil {
		query = "SELECT blob FROM garbage WHERE NOT EXISTS (SELECT 1 FROM objects WHERE objects.blob=garbage.blob) LIMIT 256"
	}
	rows, err := i.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []string{}
	for rows.Next() {
		var value string
		if err = rows.Scan(&value); err != nil {
			return nil, err
		}
		result = append(result, value)
	}
	return result, rows.Err()
}
func (i *SQLiteIndex) ForgetGarbage(ctx context.Context, blob string) error {
	_, err := i.db.ExecContext(ctx, "DELETE FROM garbage WHERE blob=?", blob)
	return err
}
func (i *SQLiteIndex) String() string { return fmt.Sprintf("SQLiteIndex(%s)", i.generation) }
