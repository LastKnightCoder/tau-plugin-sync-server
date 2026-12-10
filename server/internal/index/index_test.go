package index

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestConcurrentMutationsAndFailedLogRemainAtomic(t *testing.T) {
	ctx := context.Background()
	index, err := NewSQLiteIndex(filepath.Join(t.TempDir(), "index.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	head, _ := index.Changes(ctx, "space", "", 256)
	var workers sync.WaitGroup
	results := make(chan int64, 80)
	failures := make(chan error, 80)
	for n := 0; n < 40; n++ {
		workers.Add(1)
		go func(n int) {
			defer workers.Done()
			key := fmt.Sprintf("key-%d", n)
			put, err := index.Put(ctx, "space", Object{Path: key, Blob: key, Hash: key, Size: 1}, false)
			if err != nil {
				failures <- err
				return
			}
			results <- put.Seq
			deleted, err := index.Delete(ctx, "space", []string{key})
			if err != nil {
				failures <- err
				return
			}
			results <- deleted.Seq
		}(n)
	}
	workers.Wait()
	close(failures)
	close(results)
	for err := range failures {
		t.Fatal(err)
	}
	seen := map[int64]bool{}
	for sequence := range results {
		if sequence < 1 || seen[sequence] {
			t.Fatalf("repeated sequence %d", sequence)
		}
		seen[sequence] = true
	}
	batch, err := index.Changes(ctx, "space", head.Cursor, 256)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Changes) != 80 || len(seen) != 80 {
		t.Fatal("missing mutation")
	}
	for n := int64(1); n <= 80; n++ {
		if !seen[n] {
			t.Fatalf("sequence gap %d", n)
		}
	}
	if _, err = index.db.Exec(`CREATE TRIGGER reject_log BEFORE INSERT ON changes BEGIN SELECT RAISE(ABORT,'log failed');END`); err != nil {
		t.Fatal(err)
	}
	_, err = index.Put(ctx, "space", Object{Path: "rejected", Blob: "blob", Hash: "hash", Size: 1}, false)
	if err == nil {
		t.Fatal("log failure was ignored")
	}
	if _, err = index.Get(ctx, "space", "rejected"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("metadata survived aborted log transaction")
	}
	after, _ := index.Changes(ctx, "space", batch.Cursor, 256)
	if len(after.Changes) != 0 {
		t.Fatal("failed write entered feed")
	}
}

func TestCursorRetentionRebuildAndNamespaceIsolation(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "index.db")
	index, err := NewSQLiteIndex(path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	index.Now = func() time.Time { return now }
	initial, _ := index.Changes(ctx, "a", "", 2)
	for _, key := range []string{"z", "y", "a"} {
		if _, err = index.Put(ctx, "a", Object{Path: key, Blob: key, Hash: key, Size: 1}, false); err != nil {
			t.Fatal(err)
		}
	}
	first, _ := index.Changes(ctx, "a", initial.Cursor, 2)
	if !first.HasMore || first.Changes[0].Path != "z" {
		t.Fatal("feed used key order")
	}
	last, _ := index.Changes(ctx, "a", first.Cursor, 2)
	if len(last.Changes) != 1 || last.Changes[0].Path != "a" {
		t.Fatal("late earlier key lost")
	}
	if _, err = index.Changes(ctx, "b", last.Cursor, 2); !errors.Is(err, ErrCursor) {
		t.Fatal("cross namespace cursor accepted")
	}
	if err = index.Prune(ctx, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	expired, _ := index.Changes(ctx, "a", initial.Cursor, 2)
	if !expired.ResetRequired {
		t.Fatal("pruned cursor accepted")
	}
	stable, _ := index.Changes(ctx, "a", last.Cursor, 2)
	if stable.ResetRequired {
		t.Fatal("current cursor invalidated")
	}
	index.Close()
	index, err = NewSQLiteIndex(path)
	if err != nil {
		t.Fatal(err)
	}
	resumed, _ := index.Changes(ctx, "a", last.Cursor, 2)
	if resumed.ResetRequired {
		t.Fatal("restart discarded durable generation")
	}
	index.Close()
	rebuilt, err := NewSQLiteIndex(filepath.Join(t.TempDir(), "rebuilt.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer rebuilt.Close()
	reset, _ := rebuilt.Changes(ctx, "a", last.Cursor, 2)
	if !reset.ResetRequired {
		t.Fatal("rebuilt database accepted old cursor")
	}
}

func TestImmutableRetryAndDeletionPreserveMonotonicPosition(t *testing.T) {
	ctx := context.Background()
	index, err := NewSQLiteIndex(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	original := Object{Path: "key", Blob: "first", Hash: "same", Size: 1}
	first, _ := index.Put(ctx, "space", original, true)
	original.Blob = "retry"
	repeat, err := index.Put(ctx, "space", original, true)
	if err != nil || repeat.Changed {
		t.Fatal("idempotent retry changed feed")
	}
	original.Hash = "different"
	if _, err = index.Put(ctx, "space", original, true); !errors.Is(err, ErrConflict) {
		t.Fatal("immutable overwrite allowed")
	}
	head, _ := index.Changes(ctx, "space", "", 256)
	deleted, err := index.Delete(ctx, "space", []string{"key"})
	if err != nil || deleted.Seq <= first.Seq {
		t.Fatal("delete sequence regressed")
	}
	if _, err = index.Delete(ctx, "space", []string{"key"}); err != nil {
		t.Fatal(err)
	}
	batch, _ := index.Changes(ctx, "space", head.Cursor, 256)
	if len(batch.Changes) != 1 || batch.Changes[0].Type != "delete" {
		t.Fatal("missing deletion tombstone")
	}
	if err = index.Prune(ctx, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	next, err := index.Put(ctx, "space", Object{Path: "new", Blob: "next", Hash: "next", Size: 1}, false)
	if err != nil || next.Seq <= deleted.Seq {
		t.Fatal("pruning reused sequence")
	}
}
