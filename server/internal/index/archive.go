package index

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/taunote/tau-sync-server/internal/config"
	"github.com/taunote/tau-sync-server/internal/store"
)

var (
	ErrArchiveInvalid     = errors.New("archive_invalid")
	ErrArchiveDenied      = errors.New("archive_forbidden")
	ErrArchiveJoinExpired = errors.New("archive_join_expired")
	archiveDigest         = regexp.MustCompile(`^[0-9a-f]{64}$`)
	archiveRound          = regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$`)
)

func archiveHash(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func archiveScopeRoot(scope config.ArchiveScope) (string, error) {
	if scope.Source == "" || scope.Epoch == "" {
		return "", ErrArchiveInvalid
	}
	encoded, err := archiveCanonical([]string{scope.Source, scope.Epoch})
	if err != nil {
		return "", err
	}
	return "tau-replica-v1/" + archiveHash(encoded) + "/", nil
}

func (i *SQLiteIndex) archiveTarget(ns, root string) string {
	return archiveHash([]byte(i.generation + "/" + ns + "/" + root))
}

func archiveCanonical(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	// Go structs emit declaration order, whereas the protocol sorts object keys.
	var object any
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err = d.Decode(&object); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err = enc.Encode(object); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

func archiveCounter(s string, zero bool) (int64, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 || (!zero && n == 0) || strconv.FormatInt(n, 10) != s {
		return 0, ErrArchiveInvalid
	}
	return n, nil
}

type archiveVector map[string]string

func (v archiveVector) valid() bool {
	if v == nil {
		return false
	}
	for k, s := range v {
		if _, err := archiveCounter(s, true); err != nil || !config.ValidActor(k) {
			return false
		}
	}
	return true
}
func (v archiveVector) sequence(actor string) int64 {
	n, _ := archiveCounter(v[actor], true)
	return n
}
func (v archiveVector) covers(required archiveVector) bool {
	for actor := range required {
		if v.sequence(actor) < required.sequence(actor) {
			return false
		}
	}
	return true
}

type archiveParent struct {
	config.ArchiveScope
	Target   string        `json:"target"`
	Parent   string        `json:"parent"`
	Members  []string      `json:"members"`
	Revision int64         `json:"revision"`
	Covered  archiveVector `json:"covered"`
}
type archiveTask struct {
	archiveParent
	Owner     string        `json:"owner"`
	Round     string        `json:"round"`
	Candidate archiveVector `json:"candidate"`
	Compact   bool          `json:"compact,omitempty"`
	Objects   bool          `json:"objects,omitempty"`
}
type archiveCommit struct {
	Root string      `json:"root"`
	Task archiveTask `json:"task"`
}
type archiveHead struct {
	archiveParent
	Since     int64          `json:"since"`
	Reclaimed bool           `json:"reclaimed"`
	Task      *archiveTask   `json:"task,omitempty"`
	Committed *archiveCommit `json:"committed,omitempty"`
	Blocked   bool           `json:"blocked,omitempty"`
	Objects   bool           `json:"objects,omitempty"`
}
type archiveReport struct {
	Format    config.ArchiveDataScope
	Sequence  int64
	Clock     int64
	Applied   archiveVector
	Settled   bool
	Watermark string
}
type archiveLedger struct {
	JoinExpires map[string]int64
	Invitations map[string]bool   `json:",omitempty"`
	Witnesses   map[string]string `json:",omitempty"`
	History     string            `json:",omitempty"`
	Profiles    map[string]int
	Pending     map[string]bool `json:",omitempty"`
	Head        archiveHead
	Clock       int64
	Credentials map[string]string
	Retired     map[string]bool
	Reports     map[string]archiveReport
}
type archiveStore struct {
	automatic             bool
	namespace, root, data string
	blobs                 store.BlobStore
	credentials           map[string]bool
	fixedMembers          []string
	collect               bool
}
type archiveCredential struct{}

func ArchiveProtected(ctx context.Context) bool { return ctx.Value(archiveCredential{}) != nil }

func (s *archiveStore) save(tx *sql.Tx, l *archiveLedger) error {
	body, err := json.Marshal(l)
	if err != nil {
		return err
	}
	_, err = tx.Exec("INSERT OR REPLACE INTO archive_ledger(namespace,ledger) VALUES(?,?)", s.control(), body)
	return err
}

type archiveReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *archiveStore) load(ctx context.Context, db archiveReader) (*archiveLedger, error) {
	var raw []byte
	if err := db.QueryRowContext(ctx, "SELECT ledger FROM archive_ledger WHERE namespace=?", s.control()).Scan(&raw); err != nil {
		return nil, err
	}
	var l archiveLedger
	if json.Unmarshal(raw, &l) != nil || l.Profiles == nil || l.Credentials == nil || l.Retired == nil || l.Reports == nil || !l.Head.Covered.valid() || len(l.Head.Members) == 0 {
		return nil, ErrArchiveInvalid
	}
	return &l, nil
}

// Persist the protection even if a restart omits this namespace from configuration.
func (i *SQLiteIndex) ConfigureArchives(configured map[string]config.Archive, blobs store.BlobStore) error {
	tx, err := i.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec(`CREATE TABLE IF NOT EXISTS archive_ledger(namespace TEXT PRIMARY KEY, ledger BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS archive_joining(scope TEXT PRIMARY KEY,expires INTEGER NOT NULL) WITHOUT ROWID;
 CREATE TABLE IF NOT EXISTS archive_enrollment(scope TEXT NOT NULL,actor TEXT NOT NULL,credential TEXT NOT NULL,digest TEXT NOT NULL,fork INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(scope,actor)) WITHOUT ROWID;
 CREATE TABLE IF NOT EXISTS archive_uploads(blob TEXT PRIMARY KEY);
 CREATE TABLE IF NOT EXISTS archive_tail(namespace TEXT NOT NULL,actor TEXT NOT NULL,sequence INTEGER NOT NULL,clock INTEGER NOT NULL,digest TEXT NOT NULL,PRIMARY KEY(namespace,actor,sequence)) WITHOUT ROWID;
 CREATE TABLE IF NOT EXISTS archive_holds(namespace TEXT NOT NULL,actor TEXT NOT NULL,object TEXT NOT NULL,PRIMARY KEY(namespace,actor,object)) WITHOUT ROWID;`); err != nil {
		return err
	}
	stores := map[string]*archiveStore{}
	rows, err := tx.Query("SELECT namespace,ledger FROM archive_ledger")
	if err != nil {
		return err
	}
	for rows.Next() {
		var ns string
		var raw []byte
		if err = rows.Scan(&ns, &raw); err != nil {
			rows.Close()
			return err
		}
		if physical, root, auto := strings.Cut(ns, "#"); auto {
			var l archiveLedger
			if json.Unmarshal(raw, &l) != nil {
				rows.Close()
				return ErrArchiveInvalid
			}
			expected, err := archiveScopeRoot(l.Head.ArchiveScope)
			if _, manual := configured[physical]; manual || err != nil || root != expected || l.Head.Target != i.archiveTarget(physical, root) {
				rows.Close()
				return ErrArchiveInvalid
			}
			continue
		}
		stores[ns] = &archiveStore{namespace: ns}
	}
	if err = rows.Close(); err != nil {
		return err
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for ns, a := range configured {
		if !a.Valid() {
			return ErrArchiveInvalid
		}
		root, err := archiveScopeRoot(a.Scope)
		if err != nil {
			return err
		}
		target := i.archiveTarget(ns, root)
		s := &archiveStore{namespace: ns, fixedMembers: a.Members, root: root, data: root + "data/epoch-" + strconv.Itoa(a.Scope.ProtocolEpoch) + "/", blobs: blobs, credentials: map[string]bool{}, collect: a.AllowCollection == nil || *a.AllowCollection}
		l, err := s.load(context.Background(), tx)
		if errors.Is(err, sql.ErrNoRows) {
			var occupied bool
			if err = tx.QueryRow("SELECT EXISTS(SELECT 1 FROM objects WHERE namespace=?)", ns).Scan(&occupied); err != nil {
				return err
			}
			if occupied && !a.ImportExisting {
				return ErrArchiveInvalid
			}
			members := slices.Clone(a.Members)
			slices.Sort(members)
			since := i.Now().UnixMilli()
			if a.Since != nil {
				since = *a.Since
			}
			l = &archiveLedger{
				Profiles:    map[string]int{a.Scope.Profile: a.Scope.SchemaRevision},
				Head:        archiveHead{archiveParent: archiveParent{ArchiveScope: a.Scope, Target: target, Parent: a.Scope.Checkpoint, Members: members, Revision: 1, Covered: archiveVector{}}, Since: since},
				Credentials: map[string]string{}, Retired: map[string]bool{}, Reports: map[string]archiveReport{},
			}
			if !a.ImportExisting && (a.DataScope != nil || a.SchemaHistory != "") {
				return ErrArchiveInvalid
			}
			if a.ImportExisting {
				if !occupied {
					return ErrArchiveInvalid
				}
				if err = s.importExisting(tx, l, a); err != nil {
					return err
				}
			}
		} else if err != nil {
			return err
		}
		if l.Head.ArchiveScope != a.Scope || l.Head.Target != target {
			return ErrArchiveInvalid
		}
		if l.Invitations == nil {
			l.Invitations = map[string]bool{}
		}
		bind := func(actor, token string) error {
			digest := archiveHash([]byte(token))
			previous, known := l.Credentials[digest]
			if token == "" || s.credentials[digest] || (known && actor != "" && previous != actor) || (known && (actor == "") != l.Invitations[digest]) {
				return ErrArchiveInvalid
			}
			if !known {
				l.Credentials[digest] = actor
				if actor == "" {
					l.Invitations[digest] = true
				}
			}
			s.credentials[digest] = true
			return nil
		}
		for actor, token := range a.Tokens {
			if err = bind(actor, token); err != nil {
				return err
			}
		}
		for _, token := range a.InviteTokens {
			if err = bind("", token); err != nil {
				return err
			}
		}
		if err = s.save(tx, l); err != nil {
			return err
		}
		stores[ns] = s
	}
	if _, err = tx.Exec("CREATE INDEX IF NOT EXISTS objects_by_blob ON objects(blob)"); err != nil {
		return err
	}
	if err = abandonArchiveUploads(tx, ""); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	i.blobs = blobs
	i.archives = stores
	return nil
}

func (i *SQLiteIndex) ArchiveAccess(ctx context.Context, ns, token string) (context.Context, error) {
	s := i.archives[ns]
	if s == nil {
		return ctx, nil
	}
	digest := archiveHash([]byte(token))
	if !s.credentials[digest] {
		return ctx, ErrArchiveDenied
	}
	l, err := s.load(ctx, i.db)
	if err != nil {
		return ctx, err
	}
	actor, known := l.Credentials[digest]
	if !known || l.Retired[actor] {
		return ctx, ErrArchiveDenied
	}
	return context.WithValue(ctx, archiveCredential{}, digest), nil
}
func (s *archiveStore) authorized(ctx context.Context, tx *sql.Tx) (*archiveLedger, string, error) {
	digest := s.credential(ctx)
	if digest == "" || (!s.automatic && !s.credentials[digest]) {
		return nil, "", ErrArchiveDenied
	}
	l, err := s.load(ctx, tx)
	if err != nil {
		return nil, "", err
	}
	actor, known := l.Credentials[digest]
	if (!known && !s.automatic) || l.Retired[actor] {
		return nil, "", ErrArchiveDenied
	}
	return l, actor, nil
}

func (s *archiveStore) readBlob(ctx context.Context, o Object) ([]byte, error) {
	if !strings.HasPrefix(o.Path, s.root) || o.Size < 0 || o.Size > 128<<20 {
		return nil, ErrArchiveInvalid
	}
	r, err := s.blobs.Open(ctx, o.Blob)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	b, err := io.ReadAll(io.LimitReader(r, o.Size+1))
	if err != nil || int64(len(b)) != o.Size || archiveHash(b) != o.Hash {
		return nil, ErrArchiveInvalid
	}
	return b, nil
}
func (s *archiveStore) reader(ctx context.Context, tx *sql.Tx) func(string) ([]byte, error) {
	return func(key string) ([]byte, error) {
		o := Object{Path: key}
		if err := tx.QueryRowContext(ctx, "SELECT blob,size,hash FROM objects WHERE namespace=? AND key=?", s.namespace, key).Scan(&o.Blob, &o.Size, &o.Hash); err != nil {
			return nil, err
		}
		return s.readBlob(ctx, o)
	}
}

func archiveDecode(raw []byte, out any) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if !utf8.Valid(raw) || d.Decode(out) != nil || d.Decode(new(any)) != io.EOF {
		return ErrArchiveInvalid
	}
	return nil
}

// The physical names are server-generated, never supplied by archive commands.
// Move interrupted writes to the existing garbage queue on the next startup.
func (i *SQLiteIndex) ReserveArchiveUpload(ctx context.Context, ns, blob string) error {
	if !ArchiveProtected(ctx) && automaticCredential(ctx) == "" || !strings.HasPrefix(blob, ns+"/") || len(blob) != len(ns)+49 {
		return ErrArchiveDenied
	}
	result, err := i.db.ExecContext(ctx, "INSERT INTO archive_uploads SELECT ? WHERE NOT EXISTS(SELECT 1 FROM objects WHERE blob=?) AND NOT EXISTS(SELECT 1 FROM garbage WHERE blob=?)", blob, blob, blob)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return ErrArchiveDenied
	}
	return nil
}

func abandonArchiveUploads(tx *sql.Tx, blob string) error {
	for _, suffix := range []string{"", ".pending"} {
		if _, err := tx.Exec("INSERT OR IGNORE INTO garbage SELECT blob||? FROM archive_uploads WHERE (?='' OR blob=?)", suffix, blob, blob); err != nil {
			return err
		}
	}
	_, err := tx.Exec("DELETE FROM archive_uploads WHERE ?='' OR blob=?", blob, blob)
	return err
}
func (i *SQLiteIndex) AbandonArchiveUpload(ctx context.Context, blob string) error {
	if blob == "" {
		return ErrArchiveInvalid
	}
	tx, err := i.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = abandonArchiveUploads(tx, blob); err != nil {
		return err
	}
	return tx.Commit()
}
