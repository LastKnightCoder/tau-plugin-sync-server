package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"
)

var ErrKey = errors.New("invalid_object_key")

type Blob struct {
	Size int64
	Hash string
}
type BlobStore interface {
	Write(context.Context, string, io.Reader) (Blob, error)
	Open(context.Context, string) (io.ReadCloser, error)
	Delete(context.Context, string) error
	Ready(context.Context) error
}

func ValidateKey(key string) error {
	if key == "" || len(key) > 4096 || !utf8.ValidString(key) || strings.ContainsAny(key, "\\:") || filepath.IsAbs(key) {
		return ErrKey
	}
	for _, r := range key {
		if unicode.IsControl(r) {
			return ErrKey
		}
	}
	for _, part := range strings.Split(key, "/") {
		if part == "" || part == "." || part == ".." {
			return ErrKey
		}
	}
	return nil
}

type LocalFSStore struct{ root *os.Root }

func NewLocalFSStore(path string) (*LocalFSStore, error) {
	if err := os.MkdirAll(path, 0700); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	return &LocalFSStore{root: root}, nil
}
func (s *LocalFSStore) Close() error { return s.root.Close() }
func (s *LocalFSStore) Ready(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := s.root.Stat(".")
	return err
}
func (s *LocalFSStore) Write(ctx context.Context, key string, src io.Reader) (Blob, error) {
	if err := ValidateKey(key); err != nil {
		return Blob{}, err
	}
	dir := filepath.Dir(key)
	if err := s.root.MkdirAll(dir, 0700); err != nil {
		return Blob{}, err
	}
	temporary := key + ".pending"
	file, err := s.root.OpenFile(temporary, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return Blob{}, err
	}
	complete := false
	defer func() {
		file.Close()
		if !complete {
			s.root.Remove(temporary)
		}
	}()
	hash := sha256.New()
	buffer := make([]byte, 64*1024)
	var size int64
	for {
		if err = ctx.Err(); err != nil {
			return Blob{}, err
		}
		n, readErr := src.Read(buffer)
		if n > 0 {
			written, writeErr := io.MultiWriter(file, hash).Write(buffer[:n])
			size += int64(written)
			if writeErr != nil {
				return Blob{}, writeErr
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return Blob{}, readErr
		}
	}
	if err = file.Sync(); err != nil {
		return Blob{}, err
	}
	if err = file.Close(); err != nil {
		return Blob{}, err
	}
	if err = s.root.Rename(temporary, key); err != nil {
		return Blob{}, err
	}
	directory, err := s.root.Open(dir)
	if err != nil {
		return Blob{}, err
	}
	err = directory.Sync()
	directory.Close()
	if err != nil {
		return Blob{}, err
	}
	complete = true
	return Blob{Size: size, Hash: hex.EncodeToString(hash.Sum(nil))}, nil
}
func (s *LocalFSStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := ValidateKey(key); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.root.Open(key)
}
func (s *LocalFSStore) Delete(ctx context.Context, key string) error {
	if err := ValidateKey(key); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := s.root.Remove(key)
	if os.IsNotExist(err) {
		return nil
	}
	return err
}
