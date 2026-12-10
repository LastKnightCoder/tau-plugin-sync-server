package store

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

type brokenReader struct{ done bool }

func (r *brokenReader) Read(value []byte) (int, error) {
	if !r.done {
		r.done = true
		return copy(value, "partial"), nil
	}
	return 0, errors.New("interrupted")
}
func TestAtomicWriteRetainsPreviousObjectOnFailure(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	storage, err := NewLocalFSStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	original := []byte{0, 255, 1, 2, 3}
	if _, err = storage.Write(ctx, "space/key", bytes.NewReader(original)); err != nil {
		t.Fatal(err)
	}
	if _, err = storage.Write(ctx, "space/key", &brokenReader{}); err == nil {
		t.Fatal("interrupted write succeeded")
	}
	reader, err := storage.Open(ctx, "space/key")
	if err != nil {
		t.Fatal(err)
	}
	actual, _ := io.ReadAll(reader)
	reader.Close()
	if !bytes.Equal(actual, original) {
		t.Fatal("partial bytes replaced durable object")
	}
	if _, err = os.Stat(filepath.Join(root, "space/key.pending")); !os.IsNotExist(err) {
		t.Fatal("temporary file leaked")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = storage.Write(cancelled, "space/cancelled", bytes.NewReader(original)); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled write succeeded")
	}
	if _, err = storage.Open(ctx, "space/cancelled"); !os.IsNotExist(err) {
		t.Fatal("cancelled object visible")
	}
}
func TestPathTraversalAndSymlinkEscapeAreRejected(t *testing.T) {
	ctx := context.Background()
	storage, err := NewLocalFSStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	for _, key := range []string{"../secret", "/absolute", "C:/absolute", "a//b", "a/../b", "a/./b", "a\\b", "", "a\x00b"} {
		if _, err = storage.Write(ctx, key, bytes.NewReader([]byte("bad"))); !errors.Is(err, ErrKey) {
			t.Errorf("accepted %q", key)
		}
	}
	outside := t.TempDir()
	if err = os.Symlink(outside, filepath.Join(storage.root.Name(), "link")); err != nil {
		t.Fatal(err)
	}
	if _, err = storage.Write(ctx, "link/escaped", bytes.NewReader([]byte("bad"))); err == nil {
		t.Fatal("symlink escaped root")
	}
	if _, err = os.Stat(filepath.Join(outside, "escaped")); !os.IsNotExist(err) {
		t.Fatal("wrote outside root")
	}
}
