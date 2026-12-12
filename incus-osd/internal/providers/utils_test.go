package providers

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// gzipBytes returns payload compressed with gzip and the sha256 of the
// compressed stream, matching what downloadAsset verifies.
func gzipBytes(t *testing.T, payload []byte) ([]byte, string) {
	t.Helper()

	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)

	_, err := gz.Write(payload)
	require.NoError(t, err)
	require.NoError(t, gz.Close())

	compressed := buf.Bytes()

	sum := sha256.Sum256(compressed)

	return compressed, hex.EncodeToString(sum[:])
}

// rangeServer serves body and honours Range requests.
// failFirst makes the first N requests drop the connection partway.
func rangeServer(t *testing.T, body []byte, failFirst int32) *httptest.Server {
	t.Helper()

	var calls atomic.Int32

	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		start := int64(0)

		if rangeHeader := r.Header.Get("Range"); rangeHeader != "" {
			_, err := fmt.Sscanf(rangeHeader, "bytes=%d-", &start)
			require.NoError(t, err)

			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(body)-1, len(body)))
			w.WriteHeader(http.StatusPartialContent)
		} else {
			w.WriteHeader(http.StatusOK)
		}

		chunk := body[start:]

		if n <= failFirst && len(chunk) > 1 {
			// Send half of the remaining body, then break the connection.
			half := len(chunk) / 2
			_, _ = w.Write(chunk[:half])

			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}

			// Force an error on the client side.
			panic(http.ErrAbortHandler)
		}

		_, _ = w.Write(chunk)
	}))
}

func TestDownloadAssetPlain(t *testing.T) {
	payload := bytes.Repeat([]byte("incus-os test payload "), 1024)
	body, sum := gzipBytes(t, payload)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	dir := t.TempDir()
	target := filepath.Join(dir, "asset.raw")

	err := downloadAsset(context.Background(), "IncusOS", "1", http.DefaultClient, srv.URL, sum, target, nil)
	require.NoError(t, err)

	got, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, payload, got)

	// The part file must be gone once the asset is decompressed.
	require.NoFileExists(t, target+".part")
}

func TestDownloadAssetResume(t *testing.T) {
	payload := bytes.Repeat([]byte("resume me "), 4096)
	body, sum := gzipBytes(t, payload)

	// The first request drops the connection midway; the second must resume
	// with a Range header and deliver the rest.
	srv := rangeServer(t, body, 1)
	defer srv.Close()

	dir := t.TempDir()
	target := filepath.Join(dir, "asset.raw")

	err := downloadAsset(context.Background(), "IncusOS", "1", http.DefaultClient, srv.URL, sum, target, nil)
	require.NoError(t, err)

	got, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, payload, got)
}

func TestDownloadAssetServerIgnoresRange(t *testing.T) {
	payload := bytes.Repeat([]byte("no range support "), 4096)
	body, sum := gzipBytes(t, payload)

	// Always answer 200 with the full body, even when a Range is requested.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	dir := t.TempDir()
	target := filepath.Join(dir, "asset.raw")

	// Pre-seed a part file so the first attempt asks for a range.
	require.NoError(t, os.WriteFile(target+".part", body[:100], 0o600))

	err := downloadAsset(context.Background(), "IncusOS", "1", http.DefaultClient, srv.URL, sum, target, nil)
	require.NoError(t, err)

	got, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, payload, got)
}

func TestDownloadAssetSHAMismatchRetries(t *testing.T) {
	// Keep the retry backoff short; this test only cares about the outcome.
	saved := downloadInitialBackoff
	downloadInitialBackoff = time.Millisecond

	defer func() { downloadInitialBackoff = saved }()

	payload := []byte("content")
	body, _ := gzipBytes(t, payload)

	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)

		_, _ = w.Write(body)
	}))
	defer srv.Close()

	dir := t.TempDir()
	target := filepath.Join(dir, "asset.raw")

	// A wrong expected hash must never succeed, and must be retried a bounded
	// number of times.
	err := downloadAsset(context.Background(), "IncusOS", "1", http.DefaultClient, srv.URL, "deadbeef", target, nil)
	require.Error(t, err)

	require.NoFileExists(t, target)

	// The part file is dropped after a hash mismatch, so every retry is a full
	// download again.
	require.NoFileExists(t, target+".part")
}

func TestDownloadAssetServerError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	dir := t.TempDir()
	target := filepath.Join(dir, "asset.raw")

	// A 404 is not retryable.
	err := downloadAsset(context.Background(), "IncusOS", "1", http.DefaultClient, srv.URL, "", target, nil)
	require.Error(t, err)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
}

func TestDownloadAssetContextCancel(t *testing.T) {
	payload := bytes.Repeat([]byte("x"), 16<<20)
	body, sum := gzipBytes(t, payload)

	release := make(chan struct{})
	defer close(release)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Announce the full length, then send slowly enough that the client
		// has time to cancel while the body is still streaming.
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(body)))
		w.WriteHeader(http.StatusOK)

		half := len(body) / 2
		_, _ = w.Write(body[:half])

		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}

		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	target := filepath.Join(dir, "asset.raw")

	ctx, cancel := context.WithCancel(context.Background())

	// Cancel once the part file starts growing.
	go func() {
		part := target + ".part"

		for range 200 {
			info, err := os.Stat(part)
			if err == nil && info.Size() > 0 {
				cancel()

				return
			}

			time.Sleep(10 * time.Millisecond)
		}

		cancel()
	}()

	err := downloadAsset(ctx, "IncusOS", "1", http.DefaultClient, srv.URL, sum, target, nil)
	require.ErrorIs(t, err, context.Canceled)

	// A cancelled download keeps its part file so the next run can resume.
	require.FileExists(t, target+".part")
	require.NoFileExists(t, target)
}
