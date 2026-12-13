package core

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type BlobPutResult struct {
	BlobRef     string `json:"blob_ref"`
	SizeBytes   int    `json:"size_bytes"`
	ContentType string `json:"content_type"`
}

type BlobGetResult struct {
	BlobRef   string `json:"blob_ref"`
	Content   []byte `json:"content"`
	SizeBytes int    `json:"size_bytes"`
}

// BlobPut stores content-addressed data under SWARM_HOME/blobs/<sha256> (max 10 MB).
func (s *Store) BlobPut(content []byte, contentType string) (*BlobPutResult, error) {
	if len(content) > DefaultMaxBlobBytes {
		return nil, NewProtoErr(413, "BLOB_TOO_LARGE",
			fmt.Sprintf("blob size %d exceeds limit %d bytes", len(content), DefaultMaxBlobBytes))
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	dir := filepath.Join(s.SwarmHome, "blobs")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	sum := sha256.Sum256(content)
	hashHex := hex.EncodeToString(sum[:])
	dst := filepath.Join(dir, hashHex)
	if _, err := os.Stat(dst); os.IsNotExist(err) {
		tmp := dst + ".tmp." + NewID("w")
		if err := os.WriteFile(tmp, content, 0o600); err != nil {
			return nil, err
		}
		if err := os.Rename(tmp, dst); err != nil {
			_ = os.Remove(tmp)
			return nil, err
		}
	}
	return &BlobPutResult{
		BlobRef:     "blob:sha256:" + hashHex,
		SizeBytes:   len(content),
		ContentType: contentType,
	}, nil
}

// BlobGet retrieves a stored blob by its `blob:sha256:<hex>` reference.
func (s *Store) BlobGet(blobRef string) (*BlobGetResult, error) {
	hashHex := strings.TrimPrefix(strings.TrimSpace(blobRef), "blob:sha256:")
	if len(hashHex) != 64 {
		return nil, NewProtoErr(400, "INVALID_BLOB_REF", "expected blob:sha256:<64-hex>")
	}
	for _, c := range hashHex {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return nil, NewProtoErr(400, "INVALID_BLOB_REF", "invalid sha256 hex")
		}
	}
	p := filepath.Join(s.SwarmHome, "blobs", hashHex)
	data, err := os.ReadFile(p)
	if os.IsNotExist(err) {
		return nil, NewProtoErr(404, "BLOB_NOT_FOUND", blobRef)
	}
	if err != nil {
		return nil, err
	}
	return &BlobGetResult{
		BlobRef:   "blob:sha256:" + hashHex,
		Content:   data,
		SizeBytes: len(data),
	}, nil
}

// GCBlobs removes blobs older than maxAge (default 7 days).
func (s *Store) GCBlobs(maxAge time.Duration) (int, error) {
	if maxAge <= 0 {
		maxAge = 7 * 24 * time.Hour
	}
	dir := filepath.Join(s.SwarmHome, "blobs")
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	cutoff := s.Now().Add(-maxAge)
	removed := 0
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		if info.ModTime().Before(cutoff) {
			if err := os.Remove(filepath.Join(dir, e.Name())); err == nil {
				removed++
			}
		}
	}
	return removed, nil
}
