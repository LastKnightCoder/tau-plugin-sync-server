package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/taunote/tau-sync-server/internal/auth"
	"github.com/taunote/tau-sync-server/internal/config"
	metadata "github.com/taunote/tau-sync-server/internal/index"
	"github.com/taunote/tau-sync-server/internal/notify"
	"github.com/taunote/tau-sync-server/internal/store"
)

type safeLog struct {
	mu    sync.Mutex
	bytes bytes.Buffer
}

func (s *safeLog) Write(value []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bytes.Write(value)
}
func (s *safeLog) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.bytes.String() }

type fixture struct {
	api    *API
	server *httptest.Server
	logs   *safeLog
}

func setup(t *testing.T) *fixture {
	t.Helper()
	root := t.TempDir()
	blobs, err := store.NewLocalFSStore(filepath.Join(root, "blobs"))
	if err != nil {
		t.Fatal(err)
	}
	index, err := metadata.NewSQLiteIndex(filepath.Join(root, "index.db"))
	if err != nil {
		t.Fatal(err)
	}
	configuration := config.Config{MaxObjectBytes: 1024 * 1024, RateLimit: 1000, MaxConnections: 16, AuthTimeout: 100 * time.Millisecond, Heartbeat: time.Second, IdleTimeout: 2 * time.Second, Retention: time.Hour}
	authentication, _ := auth.NewStaticTokenAuth(map[string][]string{"private-token-canary": {"a"}, "other-token": {"b"}})
	logs := &safeLog{}
	handler := New(configuration, blobs, index, notify.NewMemoryHub(), authentication, slog.New(slog.NewJSONHandler(logs, nil)))
	server := httptest.NewServer(handler)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = handler.Shutdown(ctx)
		server.Close()
		index.Close()
		blobs.Close()
	})
	return &fixture{handler, server, logs}
}
func (f *fixture) request(t *testing.T, method, path, token, namespace string, body []byte) *http.Response {
	t.Helper()
	request, err := http.NewRequest(method, f.server.URL+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	request.Header.Set("X-Tau-Namespace", namespace)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { response.Body.Close() })
	return response
}
func TestInvalidHeadChallengePrecedesObjectLookup(t *testing.T) {
	f := setup(t)
	nonce := strings.Repeat("a", 64)
	f.request(t, "PUT", "/v1/objects/proof", "private-token-canary", "a", []byte("good"))
	for _, key := range []string{"proof", "missing"} {
		for _, values := range [][]string{{""}, {"short"}, {nonce, nonce}} {
			req, err := http.NewRequest("HEAD", f.server.URL+"/v1/objects/"+key, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer private-token-canary")
			req.Header.Set("X-Tau-Namespace", "a")
			for _, value := range values {
				req.Header.Add("X-Tau-Challenge", value)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != 400 || resp.Header.Get("X-Tau-Proof") != "" {
				t.Fatalf("HEAD %s with %q: %d", key, values, resp.StatusCode)
			}
		}
	}
}

func TestChallengeChecksStoredBytes(t *testing.T) {
	f := setup(t)
	path := "/v1/objects/proof"
	f.request(t, "PUT", path, "private-token-canary", "a", []byte("good"))
	object, err := f.api.Index.Get(t.Context(), "a", "proof")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.api.Blobs.Write(t.Context(), object.Blob, strings.NewReader("evil")); err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest("HEAD", f.server.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	nonce := strings.Repeat("a", 64)
	req.Header.Set("Authorization", "Bearer private-token-canary")
	req.Header.Set("X-Tau-Namespace", "a")
	req.Header.Set("X-Tau-Challenge", nonce)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	want := sha256.Sum256([]byte("tau-object-v1\n" + nonce + "\nproof\nevil"))
	if resp.StatusCode != 200 || resp.Header.Get("ETag") != `"`+object.Hash+`"` || resp.Header.Get("X-Tau-Proof") != hex.EncodeToString(want[:]) {
		t.Fatal("challenge did not read current object bytes")
	}
	payload, _ := json.Marshal(map[string]any{"challenges": []challenge{{"proof", nonce}, {"missing", strings.Repeat("b", 64)}}})
	batch := f.request(t, "POST", "/v1/proofs", "private-token-canary", "a", payload)
	var result struct {
		Proofs []struct {
			Name  string
			Proof *string
		}
	}
	if err := json.NewDecoder(batch.Body).Decode(&result); err != nil || len(result.Proofs) != 2 || result.Proofs[0].Proof == nil || *result.Proofs[0].Proof != hex.EncodeToString(want[:]) || result.Proofs[1].Proof != nil {
		t.Fatal("batch did not verify each object independently")
	}
}

func TestBatchProofLimits(t *testing.T) {
	f := setup(t)
	request := func(batch []challenge) int {
		body, _ := json.Marshal(map[string]any{"challenges": batch})
		return f.request(t, "POST", "/v1/proofs", "private-token-canary", "a", body).StatusCode
	}
	var batch []challenge
	for i := 0; i < 17; i++ {
		name := string(rune('a' + i))
		batch = append(batch, challenge{name, strings.Repeat("0", 62) + hex.EncodeToString([]byte{byte(i)})})
	}
	if request(batch) != 400 || request([]challenge{batch[0], batch[0]}) != 400 || request(batch[:16]) != 200 {
		t.Fatal("invalid batch admission")
	}
	for _, item := range batch[:9] {
		if f.request(t, "PUT", "/v1/objects/"+item.Name, "private-token-canary", "a", make([]byte, 1024*1024)).StatusCode != 200 {
			t.Fatal("fixture upload failed")
		}
	}
	if request(batch[:8]) != 200 || request(batch[:9]) != 413 {
		t.Fatal("aggregate byte limit not enforced")
	}
}

func readFrame(t *testing.T, connection *websocket.Conn) map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, value, err := connection.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var result map[string]any
	if json.Unmarshal(value, &result) != nil {
		t.Fatal("invalid frame")
	}
	return result
}
func (f *fixture) connect(t *testing.T, token, namespace string) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	connection, _, err := websocket.Dial(ctx, strings.Replace(f.server.URL, "http:", "ws:", 1)+"/v1/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { connection.CloseNow() })
	frame, _ := json.Marshal(map[string]string{"type": "auth", "token": token, "namespace": namespace})
	if connection.Write(ctx, websocket.MessageText, frame) != nil {
		t.Fatal("auth write failed")
	}
	return connection
}
func (f *fixture) changes(t *testing.T, cursor string) metadata.Batch {
	t.Helper()
	response := f.request(t, "GET", "/v1/changes"+cursor, "private-token-canary", "a", nil)
	var batch metadata.Batch
	if err := json.NewDecoder(response.Body).Decode(&batch); err != nil {
		t.Fatal(err)
	}
	return batch
}

func TestRollupStagingWritesStayInFeedAndManifestWakesSubscribers(t *testing.T) {
	f := setup(t)
	sub := f.api.Notify.Subscribe("a")
	defer sub.Close()
	const token = "private-token-canary"
	cursor := f.changes(t, "").Cursor
	root := "tau-replica-v1/" + strings.Repeat("a", 64) + "/data/epoch-1/rollups/"
	put := func(key string) {
		if response := f.request(t, "PUT", "/v1/objects/"+root+key, token, "a", []byte(key)); response.StatusCode != 200 {
			t.Fatalf("put %s: %d", key, response.StatusCode)
		}
	}
	part := "parts/" + strings.Repeat("b", 64) + ".bin"
	index := "frame-index/" + strings.Repeat("c", 64) + ".bin"
	put(part)
	put(index)
	batch := f.changes(t, "?cursor="+cursor)
	if len(batch.Changes) != 2 || batch.Changes[0].Path != root+part || batch.Changes[1].Path != root+index {
		t.Fatalf("missing staging writes: %v", batch.Changes)
	}
	select {
	case <-sub.Events:
		t.Fatal("staging writes woke subscribers")
	default:
	}
	put("manifests/" + strings.Repeat("d", 64) + ".json")
	select {
	case <-sub.Events:
	default:
		t.Fatal("manifest did not wake subscribers")
	}
}

func TestImmutableCheckpointRepairsStayInFeedWithoutWakingSubscribers(t *testing.T) {
	f := setup(t)
	sub := f.api.Notify.Subscribe("a")
	defer sub.Close()
	const token = "private-token-canary"
	const prefix = "/v1/objects/"
	root := "tau-replica-v1/" + strings.Repeat("a", 64) + "/data/epoch-1/checkpoints/60/" + strings.Repeat("b", 64) + "/"
	put := func(key, body string) {
		t.Helper()
		request, err := http.NewRequest("PUT", f.server.URL+prefix+key, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("X-Tau-Namespace", "a")
		request.Header.Set("If-None-Match", "*")
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != 200 {
			t.Fatalf("put %s: %d", key, response.StatusCode)
		}
	}
	cursor := f.changes(t, "").Cursor
	var keys []string
	for _, body := range []string{"first", "second"} {
		hash := sha256.Sum256([]byte(body))
		key := root + "checkpoint-parts/" + hex.EncodeToString(hash[:]) + ".bin"
		put(key, body)
		keys = append(keys, key)
	}
	batch := f.changes(t, "?cursor="+cursor)
	if len(batch.Changes) != len(keys) || batch.Changes[0].Path != keys[0] || batch.Changes[1].Path != keys[1] {
		t.Fatalf("missing checkpoint repairs: %v", batch.Changes)
	}
	select {
	case <-sub.Events:
		t.Fatal("checkpoint repairs woke subscribers")
	default:
	}
	notified := func(operation string) {
		t.Helper()
		select {
		case <-sub.Events:
		default:
			t.Fatalf("%s did not wake subscribers", operation)
		}
	}
	put(root+"checkpoint.json", "manifest")
	notified("publication")
	if response := f.request(t, "PUT", prefix+keys[0], token, "a", []byte("updated")); response.StatusCode != 200 {
		t.Fatal(response.StatusCode)
	}
	notified("replacement")
	if response := f.request(t, "DELETE", prefix+keys[1], token, "a", nil); response.StatusCode != 200 {
		t.Fatal(response.StatusCode)
	}
	notified("deletion")
	put(strings.Replace(keys[0], "/epoch-1/", "/epoch-2/", 1), "first")
	notified("unknown protocol generation")
}

func TestAuthenticatedPushCRUDAndLogsNeverExposeCredentialsOrContent(t *testing.T) {
	f := setup(t)
	connection := f.connect(t, "private-token-canary", "a")
	if readFrame(t, connection)["type"] != "authenticated" {
		t.Fatal("subscription not confirmed")
	}
	for _, route := range []string{"/healthz", "/readyz"} {
		if response := f.request(t, "GET", route, "", "", nil); response.StatusCode != 200 {
			t.Fatal("health failed")
		}
	}
	head := f.request(t, "GET", "/v1/changes", "private-token-canary", "a", nil)
	var initial metadata.Batch
	_ = json.NewDecoder(head.Body).Decode(&initial)
	content := []byte("private-business-content-canary")
	put := f.request(t, "PUT", "/v1/objects/folder/data.bin", "private-token-canary", "a", content)
	if put.StatusCode != 200 {
		t.Fatal("put failed")
	}
	signal := readFrame(t, connection)
	if len(signal) != 1 || signal["type"] != "change" {
		t.Fatal("push carried state or content")
	}
	get := f.request(t, "GET", "/v1/objects/folder/data.bin", "private-token-canary", "a", nil)
	actual, _ := io.ReadAll(get.Body)
	if !bytes.Equal(actual, content) {
		t.Fatal("bytes mismatch")
	}
	exists := f.request(t, "HEAD", "/v1/objects/folder/data.bin", "private-token-canary", "a", nil)
	if exists.StatusCode != 200 || exists.ContentLength != int64(len(content)) {
		t.Fatal("HEAD mismatch")
	}
	feed := f.request(t, "GET", "/v1/changes?cursor="+initial.Cursor, "private-token-canary", "a", nil)
	var batch metadata.Batch
	_ = json.NewDecoder(feed.Body).Decode(&batch)
	if len(batch.Changes) != 1 || batch.Changes[0].Path != "folder/data.bin" {
		t.Fatal("feed lost object")
	}
	deleted := f.request(t, "POST", "/v1/objects/delete", "private-token-canary", "a", []byte(`{"names":["folder/data.bin"]}`))
	if deleted.StatusCode != 200 {
		t.Fatal("batch deletion failed")
	}
	missing := f.request(t, "GET", "/v1/objects/folder/data.bin", "private-token-canary", "a", nil)
	if missing.StatusCode != 404 {
		t.Fatal("deleted bytes readable")
	}
	_ = f.request(t, "GET", "/v1/objects/private-business-content-canary", "private-token-canary", "b", nil)
	_ = f.request(t, "GET", "/v1/changes?token=private-token-canary", "", "", nil)
	logs := f.logs.String()
	for _, secret := range []string{"private-token-canary", "private-business-content-canary"} {
		if strings.Contains(logs, secret) {
			t.Fatal("private canary leaked to logs")
		}
	}
}
func TestSocketFirstFrameAuthenticationTimeoutAndIsolation(t *testing.T) {
	f := setup(t)
	for _, sample := range []struct{ token, namespace string }{{"", "a"}, {"other-token", "a"}, {"private-token-canary", "b"}} {
		connection := f.connect(t, sample.token, sample.namespace)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, _, err := connection.Read(ctx)
		cancel()
		if websocket.CloseStatus(err) != websocket.StatusPolicyViolation {
			t.Fatal("unauthorized socket accepted")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	idle, _, err := websocket.Dial(ctx, strings.Replace(f.server.URL, "http:", "ws:", 1)+"/v1/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer idle.CloseNow()
	if _, _, err = idle.Read(ctx); err == nil {
		t.Fatal("socket without auth was retained")
	}
	if response := f.request(t, "GET", "/v1/objects/key", "other-token", "a", nil); response.StatusCode != 401 {
		t.Fatal("cross namespace HTTP accepted")
	}
}
func TestObjectLimitTraversalAndImmutableConflict(t *testing.T) {
	f := setup(t)
	if response := f.request(t, "PUT", "/v1/objects/%2e%2e/escape", "private-token-canary", "a", []byte("bad")); response.StatusCode != 400 {
		t.Fatal("path traversal accepted")
	}
	if response := f.request(t, "PUT", "/v1/objects/large", "private-token-canary", "a", make([]byte, 1024*1024+1)); response.StatusCode != 413 {
		t.Fatal("body budget ignored")
	}
	_ = f.request(t, "PUT", "/v1/objects/immutable", "private-token-canary", "a", []byte("original"))
	request, _ := http.NewRequest("PUT", f.server.URL+"/v1/objects/immutable", strings.NewReader("different"))
	request.Header.Set("Authorization", "Bearer private-token-canary")
	request.Header.Set("X-Tau-Namespace", "a")
	request.Header.Set("If-None-Match", "*")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 412 {
		t.Fatal("immutable overwrite accepted")
	}
	original := f.request(t, "GET", "/v1/objects/immutable", "private-token-canary", "a", nil)
	bytes, _ := io.ReadAll(original.Body)
	if string(bytes) != "original" {
		t.Fatal("conflict replaced original")
	}
}
func TestShutdownClosesAuthenticatedSocketsAndRejectsNewSubscriptions(t *testing.T) {
	f := setup(t)
	connection := f.connect(t, "private-token-canary", "a")
	readFrame(t, connection)
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		done <- f.api.Shutdown(ctx)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _, err := connection.Read(ctx)
	status := websocket.CloseStatus(err)
	if status != websocket.StatusGoingAway && status != websocket.StatusTryAgainLater {
		t.Fatalf("unexpected shutdown close: %d", status)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if f.api.Metrics.Connections.Load() != 0 {
		t.Fatal("connection leaked")
	}
	if response := f.request(t, "GET", "/readyz", "", "", nil); response.StatusCode != 503 {
		t.Fatal("stopped service reported ready")
	}
}
