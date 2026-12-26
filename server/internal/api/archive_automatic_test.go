package api

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/taunote/tau-sync-server/internal/config"
	"github.com/taunote/tau-sync-server/internal/index"
)

const originalBearer = "private-token-canary"

type ordinaryLibrary struct {
	*fixture
	scope      config.ArchiveScope
	root       string
	checkpoint string
}

func testDigest(value []byte) string {
	hash := sha256.Sum256(value)
	return hex.EncodeToString(hash[:])
}

func testDevice(t *testing.T) string {
	t.Helper()
	var data [32]byte
	if _, err := rand.Read(data[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(data[:])
}

func testJSON(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func ordinaryRoot(t *testing.T, source string) string {
	return "tau-replica-v1/" + testDigest(testJSON(t, []string{source, "epoch"})) + "/"
}

func seedOrdinaryLibrary(t *testing.T) *ordinaryLibrary {
	t.Helper()
	return seedOrdinaryRoot(t, setup(t), "source")
}

func seedOrdinaryRoot(t *testing.T, f *fixture, source string) *ordinaryLibrary {
	t.Helper()
	scope := config.ArchiveScope{Source: source, Epoch: "epoch", Checkpoint: "initial", Profile: strings.Repeat("a", 64), ProtocolEpoch: 1, SchemaRevision: 1}
	root := ordinaryRoot(t, scope.Source)
	lib := &ordinaryLibrary{fixture: f, scope: scope, root: root, checkpoint: root + "data/epoch-1/checkpoints/1/" + scope.Profile + "/checkpoint.json"}
	lib.put(t, lib.checkpoint, testJSON(t, map[string]any{
		"format": "checkpoint-pages-zlib-v1", "rowCount": 0, "parts": []any{}, "fieldRoots": []any{},
		"header": map[string]any{"protocol": 1, "source": scope.Source, "epoch": scope.Epoch, "id": scope.Checkpoint, "profile": scope.Profile, "rows": []any{}},
	}))
	return lib
}

func (lib *ordinaryLibrary) put(t *testing.T, key string, value []byte) {
	t.Helper()
	response := lib.request(t, "PUT", "/v1/objects/"+key, originalBearer, "a", value)
	if response.StatusCode != 200 {
		t.Fatalf("ordinary upload %d", response.StatusCode)
	}
}

func (lib *ordinaryLibrary) watermark(t *testing.T, actor, name, sequence string) string {
	t.Helper()
	scope := lib.scope
	raw := testJSON(t, map[string]any{
		"format": "tau-replica-peer", "version": 1, "source": scope.Source, "epoch": scope.Epoch,
		"kind": "watermark", "issuer": actor, "actor": actor, "sequence": sequence, "updatedAt": 1,
		"name": name, "protocolEpoch": scope.ProtocolEpoch, "schemaRevision": scope.SchemaRevision,
		"profile": scope.Profile, "checkpoint": scope.Checkpoint, "applied": map[string]string{}, "settled": true,
	})
	digest := testDigest(raw)
	lib.put(t, lib.root+"peers/"+testDigest([]byte(actor))+"/"+digest+".json", raw)
	return digest
}

func (lib *ordinaryLibrary) requestWithDevice(t *testing.T, device string, value any) *http.Response {
	t.Helper()
	request, err := http.NewRequest("POST", lib.server.URL+"/v1/archive", bytes.NewReader(testJSON(t, value)))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+originalBearer)
	request.Header.Set("X-Tau-Namespace", "a")
	request.Header.Set("X-Tau-Automatic", "1")
	if device != "" {
		request.Header.Set("X-Tau-Device", device)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { response.Body.Close() })
	return response
}

func (lib *ordinaryLibrary) enroll(t *testing.T, device, actor, digest string, members ...string) *http.Response {
	t.Helper()
	target, _ := lib.capability(t)
	return lib.requestWithDevice(t, device, map[string]any{
		"target": target, "command": "enroll", "actor": actor, "digest": digest, "members": members, "scope": lib.scope,
	})
}

func (lib *ordinaryLibrary) capability(t *testing.T) (string, bool) {
	t.Helper()
	result := lib.requestWithDevice(t, "", map[string]any{"command": "capability", "root": lib.root})
	var reply struct {
		Archive   int
		Automatic bool
		Target    string
	}
	if result.StatusCode != 200 || json.NewDecoder(result.Body).Decode(&reply) != nil || !reply.Automatic || len(reply.Target) != 64 {
		t.Fatalf("missing automatic capability, response %d", result.StatusCode)
	}
	return reply.Target, reply.Archive == 1
}

func (lib *ordinaryLibrary) active(t *testing.T) bool {
	t.Helper()
	_, active := lib.capability(t)
	return active
}
func TestAutomaticArchiveBindsEnrollmentAndStatusToTheNegotiatedTarget(t *testing.T) {
	lib := seedOrdinaryLibrary(t)
	device := testDevice(t)
	digest := lib.watermark(t, "writer", "writer", "1")
	target, _ := lib.capability(t)
	for _, command := range []string{"status", "enroll"} {
		for _, wrong := range []string{"", strings.Repeat("a", 64)} {
			input := map[string]any{"command": command, "actor": "writer"}
			if command == "enroll" {
				input["scope"] = lib.scope
				input["digest"] = digest
				input["members"] = []string{"writer"}
			} else {
				input["root"] = lib.root
			}
			if wrong != "" {
				input["target"] = wrong
			}
			if status := lib.requestWithDevice(t, device, input).StatusCode; status != 403 {
				t.Fatalf("%s accepted a missing or stale target: %d", command, status)
			}
		}
	}
	if lib.active(t) {
		t.Fatal("mismatched enrollment was persisted")
	}
	lib.enroll(t, device, "writer", digest, "writer")
	for _, test := range []struct {
		key  string
		code int
	}{{device, 200}, {testDevice(t), 403}, {"", 403}} {
		request := map[string]any{"command": "status", "root": lib.root, "actor": "writer", "target": target}
		if status := lib.requestWithDevice(t, test.key, request).StatusCode; status != test.code {
			t.Fatalf("status returned %d, want %d", status, test.code)
		}
	}
	if status := lib.requestWithDevice(t, "", map[string]any{"command": "read", "scope": lib.scope}).StatusCode; status != 200 {
		t.Fatalf("cannot read pairing head: %d", status)
	}
	if status := lib.requestWithDevice(t, testDevice(t), map[string]any{"command": "register", "scope": lib.scope, "actor": "writer"}).StatusCode; status != 403 {
		t.Fatalf("a new credential could replace a registered device: %d", status)
	}
}

func TestAutomaticArchiveDoesNotDropAnUnreportedOrForkedDevice(t *testing.T) {
	for _, mode := range []string{"unreported", "fork", "outdated"} {
		t.Run(mode, func(t *testing.T) {
			lib := seedOrdinaryLibrary(t)
			left, right := testDevice(t), testDevice(t)
			writer := lib.watermark(t, "writer", "writer", "1")
			phone := lib.watermark(t, "phone", "phone", "1")
			switch mode {
			case "unreported":
				lib.enroll(t, left, "writer", writer, "writer")
			case "fork", "outdated":
				sequence := "1"
				if mode == "outdated" {
					sequence = "2"
				}
				lib.watermark(t, "phone", "other", sequence)
				lib.enroll(t, left, "writer", writer, "phone", "writer")
				lib.enroll(t, right, "phone", phone, "phone", "writer")
			}
			if lib.active(t) {
				t.Fatal("incomplete evidence activated the archive")
			}
			lib.put(t, lib.root+"ordinary.bin", []byte("still writable"))
			if lib.request(t, "GET", "/v1/objects/"+lib.checkpoint, originalBearer, "a", nil).StatusCode != 200 {
				t.Fatal("checkpoint lost while waiting")
			}
		})
	}
}

// Stop the request after authentication and before index publication.
type gatedUpload struct {
	io.Reader
	once    sync.Once
	reached chan struct{}
	resume  chan struct{}
}

func (g *gatedUpload) Read(p []byte) (int, error) {
	g.once.Do(func() { close(g.reached); <-g.resume })
	return g.Reader.Read(p)
}
func (lib *ordinaryLibrary) startOldPut(t *testing.T, path string) (func(), <-chan int) {
	t.Helper()
	gate := &gatedUpload{Reader: strings.NewReader("prior"), reached: make(chan struct{}), resume: make(chan struct{})}
	release := sync.OnceFunc(func() { close(gate.resume) })
	t.Cleanup(release)
	r := httptest.NewRequest("PUT", "/v1/objects/"+path, gate)
	r.Header.Set("Authorization", "Bearer "+originalBearer)
	r.Header.Set("X-Tau-Namespace", "a")
	finished := make(chan int, 1)
	go func() { w := httptest.NewRecorder(); lib.api.ServeHTTP(w, r); finished <- w.Code }()
	select {
	case <-gate.reached:
	case status := <-finished:
		t.Fatalf("old upload ended before activation: %d", status)
	}
	return release, finished
}

func TestAutomaticArchiveConflictingCredentialDoesNotSupersedeOwner(t *testing.T) {
	lib := seedOrdinaryLibrary(t)
	writer, phone := testDevice(t), testDevice(t)
	digest := lib.watermark(t, "writer", "writer", "1")
	mobile := lib.watermark(t, "phone", "phone", "1")
	authorize := func(key string) bool {
		result := lib.enroll(t, key, "writer", digest, "phone", "writer")
		var reply struct{ Accepted bool }
		if result.StatusCode != 200 || json.NewDecoder(result.Body).Decode(&reply) != nil {
			t.Fatalf("enroll: %d", result.StatusCode)
		}
		return reply.Accepted
	}
	if !authorize(writer) || authorize(testDevice(t)) {
		t.Fatal("credential conflict was not detected")
	}
	if err := lib.api.Index.ConfigureArchives(nil, lib.api.Blobs); err != nil {
		t.Fatal(err)
	}
	digest = lib.watermark(t, "writer", "writer", "2")
	authorize(writer)
	lib.enroll(t, phone, "phone", mobile, "phone", "writer")
	if lib.active(t) {
		t.Fatal("a newer declaration erased a binding conflict")
	}
	lib.put(t, lib.root+"pending", []byte("still compatible"))
}

func TestAutomaticArchiveRechecksInFlightWritesAndKeepsSiblingsIndependent(t *testing.T) {
	lib := seedOrdinaryLibrary(t)
	sibling := ordinaryRoot(t, "sibling") + "keep.bin"
	late := lib.root + "delayed.bin"
	lib.put(t, sibling, []byte("other"))
	digest := lib.watermark(t, "writer", "writer", "1")
	device := testDevice(t)
	release, done := lib.startOldPut(t, late)
	reply := lib.enroll(t, device, "writer", digest, "writer")
	if reply.StatusCode != 200 || !lib.active(t) {
		t.Fatalf("could not activate with all members enrolled: %d", reply.StatusCode)
	}
	release()
	if status := <-done; status != 403 {
		t.Fatalf("old upload after activation: %d", status)
	}
	get := func(key string, want int) {
		t.Helper()
		if status := lib.request(t, "GET", "/v1/objects/"+key, originalBearer, "a", nil).StatusCode; status != want {
			t.Fatalf("GET %s got %d, want %d", key, status, want)
		}
	}
	get(late, 404)
	if err := lib.api.Index.ConfigureArchives(nil, lib.api.Blobs); err != nil {
		t.Fatal(err)
	}
	if !lib.active(t) {
		t.Fatal("active library reverted on restart")
	}
	if status := lib.request(t, "PUT", "/v1/objects/"+late, originalBearer, "a", []byte("old")).StatusCode; status != 403 {
		t.Fatalf("legacy write: %d", status)
	}
	for _, names := range [][]string{{sibling, lib.checkpoint}, {lib.checkpoint, sibling}} {
		res := lib.request(t, "POST", "/v1/objects/delete", originalBearer, "a", testJSON(t, map[string]any{"names": names}))
		if res.StatusCode != 403 {
			t.Fatalf("mixed batch delete: %d", res.StatusCode)
		}
		get(sibling, 200)
		get(lib.checkpoint, 200)
	}
	lib.put(t, sibling, []byte("edited"))
	get(sibling, 200)
	if status := lib.request(t, "DELETE", "/v1/objects/"+sibling, originalBearer, "a", nil).StatusCode; status/100 != 2 {
		t.Fatalf("ordinary delete: %d", status)
	}
	get(sibling, 404)
	get(lib.checkpoint, 200)
}

func TestAutomaticJoiningOnlyDefersItsOwnRootUntilTheLastAttemptExpires(t *testing.T) {
	lib := seedOrdinaryLibrary(t)
	other := seedOrdinaryRoot(t, lib.fixture, "other")
	var elapsed atomic.Int64
	start := time.Now()
	lib.api.Index.(*index.SQLiteIndex).Now = func() time.Time { return start.Add(time.Duration(elapsed.Load())) }
	device := testDevice(t)
	digest := lib.watermark(t, "writer", "writer", "1")
	target, _ := lib.capability(t)
	joining := func(target string, want bool) {
		t.Helper()
		result := lib.requestWithDevice(t, "", map[string]any{"command": "joining", "root": lib.root, "target": target})
		var reply map[string]bool
		if result.StatusCode != 200 || json.NewDecoder(result.Body).Decode(&reply) != nil || len(reply) != 1 {
			t.Fatalf("invalid joining response %d", result.StatusCode)
		}
		if got, ok := reply["accepted"]; !ok || got != want {
			t.Fatalf("joining got %v, want %v", reply, want)
		}
	}
	wrong, _ := other.capability(t)
	if lib.requestWithDevice(t, "", map[string]any{"command": "joining", "root": lib.root, "target": wrong}).StatusCode != 403 {
		t.Fatal("accepted a different target")
	}
	joining(target, true)
	if lib.enroll(t, device, "writer", digest, "writer").StatusCode != 200 || lib.active(t) {
		t.Fatal("ordinary pairing was overtaken")
	}
	other.enroll(t, testDevice(t), "writer", other.watermark(t, "writer", "writer", "1"), "writer")
	if !other.active(t) {
		t.Fatal("pairing on an unrelated library stalled activation")
	}
	elapsed.Store(int64(10 * time.Minute))
	joining(target, true)
	if err := lib.api.Index.ConfigureArchives(nil, lib.api.Blobs); err != nil {
		t.Fatal(err)
	}
	elapsed.Store(int64(16 * time.Minute))
	lib.enroll(t, device, "writer", digest, "writer")
	if lib.active(t) {
		t.Fatal("renewal lost on restart")
	}
	elapsed.Store(int64(26 * time.Minute))
	lib.enroll(t, device, "writer", digest, "writer")
	if !lib.active(t) {
		t.Fatal("cancelled pairing blocked takeover indefinitely")
	}
	joining(target, false)
	result := lib.requestWithDevice(t, "", map[string]any{"command": "read", "scope": lib.scope})
	var head struct{ Members []string }
	if result.StatusCode != 200 || json.NewDecoder(result.Body).Decode(&head) != nil || len(head.Members) != 1 || head.Members[0] != "writer" {
		t.Fatal("transient joining created a member")
	}
}

func TestAutomaticArchiveRequiresAConfirmedRetirementChain(t *testing.T) {
	for _, mode := range []string{"cycle", "missing-watermark", "confirmed"} {
		t.Run(mode, func(t *testing.T) {
			lib := seedOrdinaryLibrary(t)
			c := lib.watermark(t, "C", "C", "1")
			if mode != "missing-watermark" {
				lib.watermark(t, "A", "A", "1")
			}
			lib.watermark(t, "B", "B", "1")
			retire := func(issuer, actor string) {
				b := testJSON(t, map[string]any{"format": "tau-replica-peer", "version": 1, "source": lib.scope.Source, "epoch": lib.scope.Epoch, "kind": "retirement", "issuer": issuer, "actor": actor, "sequence": "2", "updatedAt": 2})
				lib.put(t, lib.root+"peers/"+testDigest([]byte(actor))+"/"+testDigest(b)+".json", b)
			}
			retire("A", "B")
			if mode == "cycle" {
				retire("B", "A")
			} else {
				retire("C", "A")
			}
			result := lib.enroll(t, testDevice(t), "C", c, "C")
			if result.StatusCode != 200 || lib.active(t) != (mode == "confirmed") {
				t.Fatalf("retirement evidence %s was misclassified", mode)
			}
		})
	}
}
