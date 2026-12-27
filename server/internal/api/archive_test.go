package api

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/taunote/tau-sync-server/internal/auth"
	"github.com/taunote/tau-sync-server/internal/config"
	"github.com/taunote/tau-sync-server/internal/index"
)

func TestArchiveInvitationBindsOnceAndRemovalSurvivesReopen(t *testing.T) {
	f := setup(t)
	token := func() string {
		var b [32]byte
		if _, err := rand.Read(b[:]); err != nil {
			t.Fatal(err)
		}
		return hex.EncodeToString(b[:])
	}
	writer, phone, invite, ordinary := token(), token(), token(), token()
	disabled := false
	scope := config.ArchiveScope{Source: "source", Epoch: "epoch", Checkpoint: "checkpoint", Profile: strings.Repeat("a", 64), ProtocolEpoch: 1, SchemaRevision: 1}
	archives := map[string]config.Archive{"a": {Scope: scope, Members: []string{"writer"}, Tokens: map[string]string{"writer": writer, "phone": phone}, InviteTokens: []string{invite}, AllowCollection: &disabled}}
	encode := func(v any) []byte {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	env := map[string]string{
		"TAU_SYNC_ARCHIVES": string(encode(archives)),
		"TAU_SYNC_TOKENS":   string(encode(map[string][]string{writer: {"a"}, phone: {"a"}, ordinary: {"a"}, invite: {"a"}})),
	}
	c, err := config.Parse(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	f.api.Auth, err = auth.NewStaticTokenAuth(c.Tokens)
	if err != nil {
		t.Fatal(err)
	}
	configure := func(a map[string]config.Archive) {
		t.Helper()
		if err := f.api.Index.ConfigureArchives(a, f.api.Blobs); err != nil {
			t.Fatal(err)
		}
		f.api.Config.Archives = a
	}
	configure(c.Archives)
	command := func(key, name, actor string, status int) *http.Response {
		t.Helper()
		response := f.request(t, http.MethodPost, "/v1/archive", key, "a", encode(map[string]any{"scope": scope, "command": name, "actor": actor}))
		if response.StatusCode != status {
			t.Fatalf("%s %q: got %d, want %d", name, actor, response.StatusCode, status)
		}
		return response
	}
	command(ordinary, "read", "", 403)
	command(invite, "register", "writer", 403)
	command(invite, "register", "phone", 403)
	command(phone, "register", "wrong", 403)
	command(phone, "register", "phone", 200)
	command(writer, "collect", "", 403)
	// Two copies of an invitation may race. Only one actor can keep the binding.
	type result struct {
		actor  string
		status int
	}
	results := make(chan result, 2)
	for _, name := range []string{"new1", "new2"} {
		req, err := http.NewRequest(http.MethodPost, f.server.URL+"/v1/archive", bytes.NewReader(encode(map[string]any{"scope": scope, "command": "register", "actor": name})))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+invite)
		req.Header.Set("X-Tau-Namespace", "a")
		go func() {
			response, err := http.DefaultClient.Do(req)
			if err != nil {
				results <- result{name, 0}
				return
			}
			response.Body.Close()
			results <- result{name, response.StatusCode}
		}()
	}
	winner, loser := <-results, <-results
	if winner.status != 200 {
		winner, loser = loser, winner
	}
	if winner.status != 200 || loser.status != 403 {
		t.Fatalf("competing registration responses: %v, %v", winner, loser)
	}
	configure(nil)
	command(writer, "read", "", 403)
	configure(c.Archives)
	command(invite, "register", loser.actor, 403)
	command(invite, "register", winner.actor, 200)
	hash := func(b []byte) string { sum := sha256.Sum256(b); return hex.EncodeToString(sum[:]) }
	put := func(token, actor string, peer []byte, header bool, expected int) string {
		t.Helper()
		path := "/v1/objects/tau-replica-v1/" + hash(encode([]string{scope.Source, scope.Epoch})) + "/peers/" + hash([]byte(actor)) + "/" + hash(peer) + ".json"
		req, err := http.NewRequest(http.MethodPut, f.server.URL+path, bytes.NewReader(peer))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-Tau-Namespace", "a")
		req.Header.Set("If-None-Match", "*")
		if header {
			req.Header.Set("X-Tau-Archive", "1")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode/100 != expected/100 || expected != 200 && resp.StatusCode != expected {
			t.Fatalf("peer put: got %d, want %d", resp.StatusCode, expected)
		}
		return path
	}
	watermark := encode(map[string]any{"format": "tau-replica-peer", "version": 1, "source": scope.Source, "epoch": scope.Epoch, "kind": "watermark", "issuer": "writer", "actor": "writer", "sequence": "1", "updatedAt": 1, "name": "writer", "protocolEpoch": 1, "schemaRevision": 1, "profile": scope.Profile, "checkpoint": scope.Checkpoint, "applied": map[string]string{}, "settled": true})
	put(writer, "writer", watermark, false, 403)
	put(writer, "writer", watermark, true, 200)
	peer := encode(map[string]any{"format": "tau-replica-peer", "version": 1, "source": scope.Source, "epoch": scope.Epoch, "kind": "retirement", "issuer": "writer", "actor": "phone", "sequence": "2", "updatedAt": 2})
	path := put(writer, "phone", peer, true, 200)
	configure(c.Archives)
	command(phone, "register", "phone", 403)
	if status := f.request(t, "GET", path, phone, "a", nil).StatusCode; status != 403 {
		t.Fatalf("removed actor can still read: %d", status)
	}
	var state struct{ Members []string }
	if err := json.NewDecoder(command(writer, "read", "", 200).Body).Decode(&state); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(state.Members, []string{winner.actor, "writer"}) {
		t.Fatalf("unexpected members: %v", state.Members)
	}
}
func TestArchiveUpgradePreservesFixedMembersAndGivesLegacyJoinsAFullLease(t *testing.T) {
	file := filepath.Join(t.TempDir(), "index.db")
	db, err := index.NewSQLiteIndex(file)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now()
	db.Now = func() time.Time { return now }
	scope := config.ArchiveScope{Source: "source", Epoch: "epoch", Checkpoint: "initial", Profile: strings.Repeat("a", 64), ProtocolEpoch: 1, SchemaRevision: 1}
	tokens := map[string]string{"desk": testDevice(t), "tablet": testDevice(t), "guest": testDevice(t)}
	archives := map[string]config.Archive{"a": {Scope: scope, Members: []string{"desk", "tablet"}, Tokens: tokens}}
	if err = db.ConfigureArchives(archives, nil); err != nil {
		t.Fatal(err)
	}
	command := func(name, actor string) []string {
		t.Helper()
		ctx, err := db.ArchiveAccess(t.Context(), "a", tokens[actor])
		if err != nil {
			t.Fatal(err)
		}
		reply, _, err := db.Archive(ctx, "a", testJSON(t, map[string]any{"command": name, "scope": scope, "actor": actor}))
		if err != nil {
			t.Fatal(err)
		}
		var head struct{ Members []string }
		if err = json.Unmarshal(testJSON(t, reply), &head); err != nil {
			t.Fatal(err)
		}
		return head.Members
	}
	command("register", "guest")
	// Earlier releases also left a join hold when a configured member retried registration.
	legacy, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	if _, err = legacy.Exec(`UPDATE archive_ledger SET ledger=json_remove(CAST(ledger AS TEXT),'$.JoinExpires');
		INSERT INTO archive_holds VALUES('a','tablet','join')`); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Hour)
	if got := command("read", "desk"); !slices.Equal(got, []string{"desk", "guest", "tablet"}) {
		t.Fatalf("upgrade dropped an in-progress pairing: %v", got)
	}
	now = now.Add(16 * time.Minute)
	if got := command("read", "desk"); !slices.Equal(got, []string{"desk", "tablet"}) {
		t.Fatalf("expired lease affected configured membership: %v", got)
	}
}

func TestArchiveConfigurationPreservesExistingOrdinaryData(t *testing.T) {
	f := setup(t)
	const token = "private-token-canary"
	const path = "/v1/objects/existing"
	input := []byte("saved")
	if status := f.request(t, "PUT", path, token, "a", input).StatusCode; status/100 != 2 {
		t.Fatalf("ordinary put: %d", status)
	}
	settings := config.Archive{Scope: config.ArchiveScope{Source: "source", Epoch: "epoch", Checkpoint: "checkpoint", Profile: strings.Repeat("a", 64), ProtocolEpoch: 1, SchemaRevision: 1}, Members: []string{"writer"}, Tokens: map[string]string{"writer": token}}
	if f.api.Index.ConfigureArchives(map[string]config.Archive{"a": settings}, f.api.Blobs) == nil {
		t.Fatal("unexpected implicit takeover of existing namespace")
	}
	response := f.request(t, "GET", path, token, "a", nil)
	var output bytes.Buffer
	if _, err := output.ReadFrom(response.Body); err != nil || !bytes.Equal(output.Bytes(), input) {
		t.Fatal("ordinary data lost after failed activation")
	}
}

func TestArchiveRestartRecoversOnlyUnfinishedUploads(t *testing.T) {
	f := setup(t)
	const token = "private-token-canary"
	scope := config.ArchiveScope{Source: "source", Epoch: "epoch", Checkpoint: "checkpoint", Profile: strings.Repeat("a", 64), ProtocolEpoch: 1, SchemaRevision: 1}
	archives := map[string]config.Archive{"a": {Scope: scope, Members: []string{"writer"}, Tokens: map[string]string{"writer": token}}}
	index, blobs := f.api.Index, f.api.Blobs
	if err := index.ConfigureArchives(archives, blobs); err != nil {
		t.Fatal(err)
	}
	ctx, err := index.ArchiveAccess(t.Context(), "a", token)
	if err != nil {
		t.Fatal(err)
	}
	root := sha256.Sum256([]byte(`["source","epoch"]`))
	key := "tau-replica-v1/" + hex.EncodeToString(root[:]) + "/resource.bin"
	req, err := http.NewRequest(http.MethodPut, f.server.URL+"/v1/objects/"+key, strings.NewReader("published"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Tau-Namespace", "a")
	req.Header.Set("X-Tau-Archive", "1")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 200 {
		t.Fatalf("PUT %d", response.StatusCode)
	}
	saved, err := index.Get(ctx, "a", key)
	if err != nil {
		t.Fatal(err)
	}
	if index.ReserveArchiveUpload(ctx, "a", saved.Blob) == nil {
		t.Fatal("live object reserved for replacement")
	}
	interrupted := "a/" + strings.Repeat("b", 48)
	other := "a/" + strings.Repeat("c", 48)
	if err := index.ReserveArchiveUpload(ctx, "a", interrupted); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{interrupted, other} {
		if _, err := blobs.Write(ctx, name, strings.NewReader("unindexed")); err != nil {
			t.Fatal(err)
		}
	}
	if err := index.ConfigureArchives(archives, blobs); err != nil {
		t.Fatal(err)
	}
	garbage, err := index.Garbage(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(garbage)
	if !slices.Equal(garbage, []string{interrupted, interrupted + ".pending"}) {
		t.Fatalf("unexpected cleanup targets: %v", garbage)
	}
}
