package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/taunote/tau-sync-server/internal/auth"
	"github.com/taunote/tau-sync-server/internal/config"
	metadata "github.com/taunote/tau-sync-server/internal/index"
	"github.com/taunote/tau-sync-server/internal/notify"
	"github.com/taunote/tau-sync-server/internal/observability"
	"github.com/taunote/tau-sync-server/internal/store"
)

// Rollup readers discover completed snapshots through the manifest.
var rollupStagingObject = regexp.MustCompile("^tau-replica-v1/[a-f0-9]{64}/data/epoch-1/rollups/(parts|frame-index)/[a-f0-9]{64}\\.bin$")

// A repairer rechecks the completed checkpoint itself. Pushing each missing part aborts older repairers.
var checkpointPart = regexp.MustCompile(`^tau-replica-v1/[a-f0-9]{64}/data/epoch-1/checkpoints/[1-9][0-9]*/[a-f0-9]{64}/checkpoint-parts/[a-f0-9]{64}\.bin$`)

type limiterEntry struct {
	since time.Time
	count int
}
type API struct {
	archiveErr    error
	draining      bool
	Config        config.Config
	Blobs         store.BlobStore
	Index         metadata.MetadataIndex
	Notify        notify.Notifier
	Auth          auth.Authenticator
	Metrics       *observability.Metrics
	Log           *slog.Logger
	objects       sync.RWMutex
	rateMu        sync.Mutex
	rates         map[string]limiterEntry
	ctx           context.Context
	cancel        context.CancelFunc
	workers       sync.WaitGroup
	connectionsMu sync.Mutex
	stopping      bool
	sockets       map[*websocket.Conn]struct{}
}

func New(configuration config.Config, blobs store.BlobStore, index metadata.MetadataIndex, notifier notify.Notifier, authentication auth.Authenticator, logger *slog.Logger) *API {
	ctx, cancel := context.WithCancel(context.Background())
	return &API{archiveErr: index.ConfigureArchives(configuration.Archives, blobs), Config: configuration, Blobs: blobs, Index: index, Notify: notifier, Auth: authentication, Log: logger, Metrics: &observability.Metrics{}, rates: map[string]limiterEntry{}, ctx: ctx, cancel: cancel, sockets: map[*websocket.Conn]struct{}{}}
}
func (a *API) fail(w http.ResponseWriter, status int, code string) {
	a.Metrics.Errors.Add(1)
	a.Log.Warn("request_rejected", "status", status, "code", code)
	writeJSON(w, status, map[string]string{"error": code})
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func (a *API) allow(r *http.Request) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	now := time.Now()
	a.rateMu.Lock()
	defer a.rateMu.Unlock()
	if len(a.rates) > 10_000 {
		for key, item := range a.rates {
			if now.Sub(item.since) > time.Minute {
				delete(a.rates, key)
			}
		}
		if len(a.rates) > 10_000 {
			return false
		}
	}
	item := a.rates[host]
	if now.Sub(item.since) >= time.Second {
		item = limiterEntry{since: now}
	}
	item.count++
	a.rates[host] = item
	return item.count <= a.Config.RateLimit
}
func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.Metrics.Requests.Add(1)
	for key := range r.URL.Query() {
		if strings.Contains(strings.ToLower(key), "token") || strings.EqualFold(key, "authorization") {
			a.fail(w, 400, "credential_query_forbidden")
			return
		}
	}
	if r.URL.Path == "/healthz" && r.Method == http.MethodGet {
		writeJSON(w, 200, map[string]bool{"ok": true})
		return
	}
	if r.URL.Path == "/readyz" && r.Method == http.MethodGet {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if a.archiveErr != nil || a.ctx.Err() != nil || a.Index.Ready(ctx) != nil || a.Blobs.Ready(ctx) != nil {
			a.fail(w, 503, "not_ready")
			return
		}
		writeJSON(w, 200, map[string]bool{"ok": true})
		return
	}
	if a.archiveErr != nil {
		a.fail(w, 503, "archive_unavailable")
		return
	}
	if !a.allow(r) {
		a.fail(w, 429, "rate_limited")
		return
	}
	if r.URL.Path == "/v1/ws" && r.Method == http.MethodGet {
		a.socket(w, r)
		return
	}
	namespace := r.Header.Get("X-Tau-Namespace")
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || a.Auth.Authorize(token, namespace) != nil {
		a.fail(w, 401, "unauthorized")
		return
	}
	ctx, err := a.Index.ArchiveAccess(r.Context(), namespace, token)
	if err != nil {
		a.fail(w, 403, "archive_forbidden")
		return
	}
	if metadata.ArchiveProtected(ctx) && (r.Method == http.MethodPut || r.Method == http.MethodDelete || r.URL.Path == "/v1/objects/delete") && r.Header.Get("X-Tau-Archive") != "1" {
		a.fail(w, 403, "archive_required")
		return
	}
	if r.Header.Get("X-Tau-Automatic") == "1" && !metadata.ArchiveProtected(ctx) {
		ctx = metadata.WithAutomatic(ctx, r.Header.Get("X-Tau-Device"))
	}
	r = r.WithContext(ctx)
	if r.URL.Path == "/metrics" && r.Method == http.MethodGet {
		writeJSON(w, 200, a.Metrics.Snapshot())
		return
	}
	switch {
	case r.URL.Path == "/v1/archive" && r.Method == http.MethodPost:
		a.archive(w, r, namespace)
	case r.URL.Path == "/v1/objects" && r.Method == http.MethodGet:
		a.list(w, r, namespace)
	case r.URL.Path == "/v1/proofs" && r.Method == http.MethodPost:
		a.batchProofs(w, r, namespace)
	case r.URL.Path == "/v1/objects/delete" && r.Method == http.MethodPost:
		a.batchDelete(w, r, namespace)
	case r.URL.Path == "/v1/changes" && r.Method == http.MethodGet:
		a.changes(w, r, namespace)
	case strings.HasPrefix(r.URL.Path, "/v1/objects/"):
		a.object(w, r, namespace, strings.TrimPrefix(r.URL.Path, "/v1/objects/"))
	default:
		a.fail(w, 404, "not_found")
	}
}
func limit(r *http.Request) (int, error) {
	value := r.URL.Query().Get("limit")
	if value == "" {
		return 256, nil
	}
	number, err := strconv.Atoi(value)
	if err != nil || number < 1 || number > 256 {
		return 0, errors.New("invalid_limit")
	}
	return number, nil
}
func (a *API) list(w http.ResponseWriter, r *http.Request, namespace string) {
	count, err := limit(r)
	prefix := r.URL.Query().Get("prefix")
	after := r.URL.Query().Get("after")
	if err != nil || (prefix != "" && store.ValidateKey(strings.TrimSuffix(prefix, "/")) != nil) || (after != "" && store.ValidateKey(after) != nil) {
		a.fail(w, 400, "invalid_list")
		return
	}
	objects, next, err := a.Index.List(r.Context(), namespace, prefix, after, count)
	if err != nil {
		a.fail(w, 500, "index_unavailable")
		return
	}
	writeJSON(w, 200, map[string]any{"files": objects, "next": next})
}
func (a *API) changes(w http.ResponseWriter, r *http.Request, namespace string) {
	count, err := limit(r)
	if err != nil {
		a.fail(w, 400, "invalid_limit")
		return
	}
	batch, err := a.Index.Changes(r.Context(), namespace, r.URL.Query().Get("cursor"), count)
	if errors.Is(err, metadata.ErrCursor) {
		a.fail(w, 400, "invalid_cursor")
		return
	}
	if err != nil {
		a.fail(w, 500, "index_unavailable")
		return
	}
	writeJSON(w, 200, batch)
}
func validNonce(nonce string) bool {
	if len(nonce) != 64 || strings.ToLower(nonce) != nonce {
		return false
	}
	_, err := hex.DecodeString(nonce)
	return err == nil
}

// The index records the upload hash, not the bytes currently readable from storage.
func objectProof(reader io.Reader, key, nonce string, expected int64) (string, bool) {
	hash := sha256.New()
	io.WriteString(hash, "tau-object-v1\n"+nonce+"\n"+key+"\n")
	size, err := io.Copy(hash, io.LimitReader(reader, expected+1))
	if err != nil || size != expected {
		return "", false
	}
	return hex.EncodeToString(hash.Sum(nil)), true
}

type challenge struct {
	Name  string `json:"name"`
	Nonce string `json:"nonce"`
}

func (a *API) batchProofs(w http.ResponseWriter, r *http.Request, namespace string) {
	var payload struct {
		Challenges []challenge `json:"challenges"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128*1024))
	if decoder.Decode(&payload) != nil || decoder.Decode(new(any)) != io.EOF || len(payload.Challenges) < 1 || len(payload.Challenges) > 16 {
		a.fail(w, 400, "invalid_challenge")
		return
	}
	names, nonces := map[string]bool{}, map[string]bool{}
	for _, item := range payload.Challenges {
		if store.ValidateKey(item.Name) != nil || !validNonce(item.Nonce) || names[item.Name] || nonces[item.Nonce] {
			a.fail(w, 400, "invalid_challenge")
			return
		}
		names[item.Name], nonces[item.Nonce] = true, true
	}
	type result struct {
		Name  string  `json:"name"`
		Proof *string `json:"proof"`
	}
	proofs := make([]result, len(payload.Challenges))
	remaining := int64(8 * 1024 * 1024)
	for i, item := range payload.Challenges {
		if r.Context().Err() != nil {
			return
		}
		proofs[i].Name = item.Name
		a.objects.RLock()
		object, err := a.Index.Get(r.Context(), namespace, item.Name)
		if err != nil {
			a.objects.RUnlock()
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			a.fail(w, 500, "index_unavailable")
			return
		}
		if object.Size < 0 || object.Size > remaining {
			a.objects.RUnlock()
			a.fail(w, 413, "proof_budget_exceeded")
			return
		}
		remaining -= object.Size
		reader, err := a.Blobs.Open(r.Context(), object.Blob)
		a.objects.RUnlock()
		if err != nil {
			continue
		}
		proof, ok := objectProof(reader, item.Name, item.Nonce, object.Size)
		reader.Close()
		if ok {
			proofs[i].Proof = &proof
		}
	}
	writeJSON(w, 200, map[string]any{"proofs": proofs})
}

func (a *API) object(w http.ResponseWriter, r *http.Request, namespace, key string) {
	if store.ValidateKey(key) != nil {
		a.fail(w, 400, "invalid_object_key")
		return
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		var nonce string
		if values := r.Header.Values("X-Tau-Challenge"); r.Method == http.MethodHead && len(values) > 0 {
			if len(values) != 1 || !validNonce(values[0]) {
				a.fail(w, 400, "invalid_challenge")
				return
			}
			nonce = values[0]
		}
		a.objects.RLock()
		object, err := a.Index.Get(r.Context(), namespace, key)
		if errors.Is(err, sql.ErrNoRows) {
			a.objects.RUnlock()
			a.fail(w, 404, "not_found")
			return
		}
		if err != nil {
			a.objects.RUnlock()
			a.fail(w, 500, "index_unavailable")
			return
		}
		reader, err := a.Blobs.Open(r.Context(), object.Blob)
		a.objects.RUnlock()
		if err != nil {
			a.fail(w, 503, "object_unavailable")
			return
		}
		defer reader.Close()
		if nonce != "" {
			proof, ok := objectProof(reader, key, nonce, object.Size)
			if !ok {
				a.fail(w, 503, "object_unavailable")
				return
			}
			w.Header().Set("X-Tau-Proof", proof)
			w.Header().Set("Cache-Control", "no-store")
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.FormatInt(object.Size, 10))
		w.Header().Set("ETag", `"`+object.Hash+`"`)
		if r.Method == http.MethodHead {
			return
		}
		size, _ := io.Copy(w, reader)
		a.Metrics.Downloaded.Add(uint64(size))
	case http.MethodPut:
		if r.ContentLength > a.Config.MaxObjectBytes {
			a.fail(w, 413, "object_too_large")
			return
		}
		random := make([]byte, 24)
		if _, err := rand.Read(random); err != nil {
			a.fail(w, 500, "storage_unavailable")
			return
		}
		blob := namespace + "/" + hex.EncodeToString(random)
		stored := false
		if metadata.TrackUpload(r.Context(), key) {
			if err := a.Index.ReserveArchiveUpload(r.Context(), namespace, blob); err != nil {
				a.fail(w, 503, "archive_unavailable")
				return
			}
			defer func() {
				if stored {
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if a.Index.AbandonArchiveUpload(ctx, blob) == nil {
					a.drainArchive()
				}
			}()
		}
		body := http.MaxBytesReader(w, r.Body, a.Config.MaxObjectBytes)
		value, err := a.Blobs.Write(r.Context(), blob, body)
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				a.fail(w, 413, "object_too_large")
			} else {
				a.fail(w, 500, "storage_unavailable")
			}
			return
		}
		a.objects.Lock()
		immutable := r.Header.Get("If-None-Match") == "*"
		mutation, err := a.Index.Put(r.Context(), namespace, metadata.Object{Path: key, Blob: blob, Size: value.Size, Hash: value.Hash}, immutable)
		if err == nil {
			stored = mutation.Changed
			a.collect(r.Context(), mutation.Garbage)
		} else if errors.Is(err, metadata.ErrConflict) || errors.Is(err, metadata.ErrArchiveDenied) || errors.Is(err, metadata.ErrArchiveInvalid) {
			_ = a.Blobs.Delete(context.Background(), blob)
		}
		a.objects.Unlock()
		if errors.Is(err, metadata.ErrArchiveDenied) || errors.Is(err, metadata.ErrArchiveInvalid) {
			a.fail(w, 403, "archive_forbidden")
			return
		}
		if errors.Is(err, metadata.ErrConflict) {
			a.fail(w, 412, "immutable_conflict")
			return
		}
		if err != nil {
			a.fail(w, 500, "index_unavailable")
			return
		}
		a.Metrics.Uploaded.Add(uint64(value.Size))
		if mutation.Changed && !mutation.ArchiveStaged && !rollupStagingObject.MatchString(key) && !(immutable && checkpointPart.MatchString(key)) {
			a.Notify.Publish(namespace, notify.Signal{Seq: mutation.Seq})
		}
		writeJSON(w, 200, map[string]bool{"ok": true})
	case http.MethodDelete:
		if err := a.delete(r.Context(), namespace, []string{key}); err != nil {
			if errors.Is(err, metadata.ErrArchiveDenied) {
				a.fail(w, 403, "archive_forbidden")
				return
			}
			a.fail(w, 500, "delete_unavailable")
			return
		}
		writeJSON(w, 200, map[string]bool{"ok": true})
	default:
		a.fail(w, 405, "method_not_allowed")
	}
}
func (a *API) collect(ctx context.Context, blobs []string) {
	for _, blob := range blobs {
		if a.Blobs.Delete(ctx, blob) == nil {
			_ = a.Index.ForgetGarbage(ctx, blob)
		}
	}
}
func (a *API) delete(ctx context.Context, namespace string, keys []string) error {
	a.objects.Lock()
	mutation, err := a.Index.Delete(ctx, namespace, keys)
	if err == nil {
		a.collect(ctx, mutation.Garbage)
	}
	a.objects.Unlock()
	if err == nil && mutation.Changed {
		a.Notify.Publish(namespace, notify.Signal{Seq: mutation.Seq})
	}
	return err
}
func (a *API) batchDelete(w http.ResponseWriter, r *http.Request, namespace string) {
	var payload struct {
		Names []string `json:"names"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2*1024*1024))
	if decoder.Decode(&payload) != nil || len(payload.Names) > 256 {
		a.fail(w, 400, "invalid_delete")
		return
	}
	seen := map[string]bool{}
	for _, key := range payload.Names {
		if store.ValidateKey(key) != nil || seen[key] {
			a.fail(w, 400, "invalid_delete")
			return
		}
		seen[key] = true
	}
	if err := a.delete(r.Context(), namespace, payload.Names); err != nil {
		if errors.Is(err, metadata.ErrArchiveDenied) {
			a.fail(w, 403, "archive_forbidden")
			return
		}
		a.fail(w, 500, "delete_unavailable")
		return
	}
	writeJSON(w, 200, map[string]any{"deleted": payload.Names})
}

func (a *API) socket(w http.ResponseWriter, r *http.Request) {
	if r.URL.RawQuery != "" {
		a.fail(w, 400, "invalid_socket_query")
		return
	}
	a.connectionsMu.Lock()
	if a.stopping || a.Metrics.Connections.Load() >= int64(a.Config.MaxConnections) {
		a.connectionsMu.Unlock()
		a.fail(w, 503, "connection_limit")
		return
	}
	a.workers.Add(1)
	a.Metrics.Connections.Add(1)
	a.connectionsMu.Unlock()
	defer a.workers.Done()
	defer a.Metrics.Connections.Add(-1)
	connection, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer connection.CloseNow()
	a.connectionsMu.Lock()
	if a.stopping {
		a.connectionsMu.Unlock()
		_ = connection.Close(websocket.StatusGoingAway, "server_shutdown")
		return
	}
	a.sockets[connection] = struct{}{}
	a.connectionsMu.Unlock()
	defer func() { a.connectionsMu.Lock(); delete(a.sockets, connection); a.connectionsMu.Unlock() }()
	connection.SetReadLimit(4096)
	ctx, cancel := context.WithCancel(a.ctx)
	defer cancel()
	authContext, authCancel := context.WithTimeout(ctx, a.Config.AuthTimeout)
	kind, bytes, err := connection.Read(authContext)
	authCancel()
	if err != nil {
		return
	}
	var message struct {
		Type      string `json:"type"`
		Token     string `json:"token"`
		Namespace string `json:"namespace"`
	}
	if kind != websocket.MessageText || json.Unmarshal(bytes, &message) != nil || message.Type != "auth" {
		_ = connection.Close(websocket.StatusPolicyViolation, "authentication_required")
		return
	}
	if header, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok {
		message.Token = header
	}
	if _, err := a.Index.ArchiveAccess(ctx, message.Namespace, message.Token); err != nil || a.Auth.Authorize(message.Token, message.Namespace) != nil {
		a.Log.Warn("socket_rejected", "code", "unauthorized")
		_ = connection.Close(websocket.StatusPolicyViolation, "unauthorized")
		return
	}
	subscription := a.Notify.Subscribe(message.Namespace)
	defer subscription.Close()
	send := func(value any) error {
		bytes, _ := json.Marshal(value)
		writeContext, done := context.WithTimeout(ctx, 5*time.Second)
		defer done()
		return connection.Write(writeContext, websocket.MessageText, bytes)
	}
	if send(map[string]any{"type": "authenticated", "heartbeatMs": a.Config.Heartbeat.Milliseconds()}) != nil {
		return
	}
	incoming := make(chan error, 1)
	go func() {
		for {
			readContext, done := context.WithTimeout(ctx, a.Config.IdleTimeout)
			kind, bytes, err := connection.Read(readContext)
			done()
			if err != nil {
				incoming <- err
				return
			}
			var frame struct {
				Type string `json:"type"`
			}
			if kind != websocket.MessageText || json.Unmarshal(bytes, &frame) != nil || frame.Type != "pong" {
				_ = connection.Close(websocket.StatusPolicyViolation, "invalid_frame")
				incoming <- errors.New("invalid_frame")
				return
			}
		}
	}()
	ticker := time.NewTicker(a.Config.Heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			_ = connection.Close(websocket.StatusGoingAway, "server_shutdown")
			return
		case <-incoming:
			return
		case _, ok := <-subscription.Events:
			if !ok {
				_ = connection.Close(websocket.StatusTryAgainLater, "resubscribe_required")
				return
			}
			if send(map[string]string{"type": "change"}) != nil {
				return
			}
		case <-ticker.C:
			if send(map[string]string{"type": "ping"}) != nil {
				return
			}
		}
	}
}
func (a *API) Maintain(ctx context.Context) error {
	if err := a.Index.Prune(ctx, time.Now().Add(-a.Config.Retention)); err != nil {
		return err
	}
	if len(a.Config.Archives) > 0 {
		a.drainArchive()
		return nil
	}
	a.objects.Lock()
	defer a.objects.Unlock()
	garbage, err := a.Index.Garbage(ctx)
	if err == nil {
		a.collect(ctx, garbage)
	}
	return err
}
func (a *API) Shutdown(ctx context.Context) error {
	a.connectionsMu.Lock()
	a.stopping = true
	for socket := range a.sockets {
		go func() { _ = socket.Close(websocket.StatusGoingAway, "server_shutdown") }()
	}
	a.connectionsMu.Unlock()
	a.Notify.Close()
	done := make(chan struct{})
	go func() { a.workers.Wait(); close(done) }()
	select {
	case <-done:
		a.cancel()
		return nil
	case <-ctx.Done():
		a.cancel()
		return ctx.Err()
	}
}

func (a *API) ArchiveError() error { return a.archiveErr }

func (a *API) archive(w http.ResponseWriter, r *http.Request, ns string) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 2<<20))
	if err != nil {
		a.fail(w, 400, "invalid_archive_request")
		return
	}
	a.objects.Lock()
	result, mutation, err := a.Index.Archive(r.Context(), ns, body)
	a.objects.Unlock()
	if err == nil && (mutation.ArchiveCommitted || mutation.Changed) {
		a.Notify.Publish(ns, notify.Signal{Seq: mutation.Seq})
		if mutation.Changed {
			a.drainArchive()
		}
	}
	if err != nil {
		switch {
		case errors.Is(err, metadata.ErrArchiveJoinExpired):
			a.fail(w, 403, "archive_join_expired")
		case errors.Is(err, metadata.ErrArchiveDenied):
			a.fail(w, 403, "archive_forbidden")
		case errors.Is(err, metadata.ErrArchiveInvalid):
			a.fail(w, 409, "archive_invalid")
		case errors.Is(err, metadata.ErrCursor):
			a.fail(w, 400, "invalid_cursor")
		default:
			a.fail(w, 503, "archive_unavailable")
		}
		return
	}
	writeJSON(w, 200, result)
}

// Committed archives never reuse physical names. Unlink in bounded batches
// after releasing the metadata transaction and the global HTTP object lock.
func (a *API) drainArchive() {
	a.connectionsMu.Lock()
	defer a.connectionsMu.Unlock()
	if a.stopping || a.draining {
		return
	}
	a.draining = true
	a.workers.Add(1)
	go func() {
		defer a.workers.Done()
		defer func() { a.connectionsMu.Lock(); a.draining = false; a.connectionsMu.Unlock() }()
		for a.ctx.Err() == nil {
			batch, err := a.Index.Garbage(a.ctx)
			if err != nil || len(batch) == 0 {
				return
			}
			progress := false
			for _, blob := range batch {
				if a.Blobs.Delete(a.ctx, blob) == nil && a.Index.ForgetGarbage(a.ctx, blob) == nil {
					progress = true
				}
			}
			if !progress {
				return
			}
		}
	}()
}
