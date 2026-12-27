package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/taunote/tau-sync-server/internal/index"
)

func TestRoundCheckReadsTheCurrentHeadAndTheNormalChangesPage(t *testing.T) {
	lib := seedOrdinaryLibrary(t)
	writer := testDevice(t)
	lib.enroll(t, writer, "writer", lib.watermark(t, "writer", "writer", "1"), "writer")
	var capability struct {
		Target    string
		SyncCheck int
	}
	respond := func(body map[string]any, dest any) {
		t.Helper()
		response := lib.requestWithDevice(t, writer, body)
		if response.StatusCode != http.StatusOK || json.NewDecoder(response.Body).Decode(dest) != nil {
			t.Fatalf("%s failed with status %d", body["command"], response.StatusCode)
		}
	}
	respond(map[string]any{"command": "capability", "root": lib.root}, &capability)
	if capability.SyncCheck != 1 {
		t.Fatal("automatic service did not negotiate joint reads")
	}
	check := func(cursor string) index.Batch {
		t.Helper()
		var head map[string]any
		respond(map[string]any{"command": "read", "scope": lib.scope}, &head)
		page := lib.changes(t, "?cursor="+cursor)
		var reply struct {
			Active bool
			Head   map[string]any
			Batch  index.Batch
		}
		sub := lib.api.Notify.Subscribe("a")
		defer sub.Close()
		respond(map[string]any{"command": "check", "actor": "writer", "target": capability.Target, "scope": lib.scope, "cursor": cursor}, &reply)
		if !reply.Active || !reflect.DeepEqual(reply.Head, head) || !reflect.DeepEqual(reply.Batch, page) {
			t.Fatal("combined check disagrees with the independent head or changes page")
		}
		select {
		case <-sub.Events:
			t.Fatal("check notified another device")
		default:
		}
		return reply.Batch
	}
	cursor := lib.changes(t, "").Cursor
	check(cursor)
	for n := range 257 {
		lib.put(t, fmt.Sprintf("ordinary/%d", n), []byte("body"))
	}
	first := check(cursor)
	if !first.HasMore || len(first.Changes) != 256 {
		t.Fatal("wrong first page boundary")
	}
	if rest := check(first.Cursor); rest.HasMore || len(rest.Changes) != 1 {
		t.Fatal("lost continuation")
	}
	if err := lib.api.Index.Prune(t.Context(), time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if !check(cursor).ResetRequired {
		t.Fatal("expired cursor treated as an empty page")
	}
}

func TestRoundCheckDeniesUnknownDevicesAndDoesNotDiscloseMetadataAfterRetirement(t *testing.T) {
	lib := seedOrdinaryLibrary(t)
	writer, phone := testDevice(t), testDevice(t)
	first := lib.watermark(t, "writer", "writer", "1")
	second := lib.watermark(t, "phone", "phone", "1")
	lib.enroll(t, writer, "writer", first, "phone", "writer")
	lib.enroll(t, phone, "phone", second, "phone", "writer")
	target, _ := lib.capability(t)
	cursor := lib.changes(t, "").Cursor
	check := func(device, actor, space, position string, want int) {
		t.Helper()
		response := lib.requestWithDevice(t, device, map[string]any{
			"command": "check", "actor": actor, "scope": lib.scope, "target": space, "cursor": position,
		})
		var payload map[string]any
		if response.StatusCode != want || json.NewDecoder(response.Body).Decode(&payload) != nil {
			t.Fatalf("check returned %d instead of %d", response.StatusCode, want)
		}
		if want == http.StatusOK {
			if !reflect.DeepEqual(payload, map[string]any{"active": true, "retired": true}) {
				t.Fatal("retired actor did not receive isolated retirement response")
			}
		} else if len(payload) != 1 || payload["error"] == nil {
			t.Fatal("denial exposed metadata")
		}
	}
	for _, id := range []string{"", testDevice(t), writer} {
		check(id, "phone", target, cursor, http.StatusForbidden)
	}
	check(writer, "writer", testDevice(t), cursor, http.StatusForbidden)
	check(writer, "writer", target, "", http.StatusBadRequest)
	retire := testJSON(t, map[string]any{
		"format": "tau-replica-peer", "version": 1, "source": lib.scope.Source, "epoch": lib.scope.Epoch,
		"kind": "retirement", "actor": "phone", "issuer": "writer", "sequence": "2", "updatedAt": 2,
	})
	lib.putAs(t, writer, "peers/"+testDigest([]byte("phone"))+"/"+testDigest(retire)+".json", retire, 200)
	check(phone, "phone", target, cursor, http.StatusOK)
	check(writer, "phone", target, cursor, http.StatusForbidden)
}
