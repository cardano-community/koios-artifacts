package fetcher

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/cardano-community/koios-artifacts/pool-meta-fetcher/internal/storage"
)

type fakeErrorSink struct {
	mu   sync.Mutex
	errs []storage.FetchError
}

func (f *fakeErrorSink) InsertFetchError(_ context.Context, e storage.FetchError, _ int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.errs = append(f.errs, e)
	return nil
}

func poolTestValidation(maxBytes int) ValidationConfig {
	return ValidationConfig{
		MinBodyBytes:        1,
		MaxBodyBytes:        maxBytes,
		AllowedContentTypes: []string{"application/json"},
		JSON: JSONValidationConfig{
			AllowAdditionalFields: true,
			MaxDepth:              8,
			MaxStringLength:       1024,
			MaxKeysPerObject:      32,
			MaxArrayLength:        32,
		},
		Hash: HashValidationConfig{Algorithm: "none"},
	}
}

func TestPoolFetcherPerPoolOptions(t *testing.T) {
	var seenUA, seenExtra string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenUA = r.Header.Get("User-Agent")
		seenExtra = r.Header.Get("X-Extra")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"name":"A","description":"long enough to exceed the default cap"}`))
	}))
	defer srv.Close()

	client := &http.Client{Timeout: time.Second}
	pf := NewPoolFetcher(client, poolTestValidation(32), 3, nil)
	pf.SetUserAgent("default-agent")
	pf.SetTimeout(time.Second)
	pf.SetExtraHeaders(map[string]string{"X-Extra": "yes"})

	w := WorkItem{PoolID: 1, PoolUpdateID: 2, PMRID: 3, URL: srv.URL, Bech32: "pool1test"}
	if r := pf.Fetch(context.Background(), w); r.Succeeded() {
		t.Errorf("expected default max_body_bytes=32 to reject body")
	}
	r := pf.FetchWithOptions(context.Background(), w, PoolFetchOptions{
		MaxBodyBytes: 1024,
		Timeout:      2 * time.Second,
		UserAgent:    "override-agent",
	})
	if !r.Succeeded() {
		t.Fatalf("override fetch failed: %v", r.Err)
	}
	if seenUA != "override-agent" {
		t.Errorf("User-Agent = %q, want override-agent", seenUA)
	}
	if seenExtra != "yes" {
		t.Errorf("X-Extra = %q, want yes", seenExtra)
	}
	if r.Validated.MetaHash != nil {
		t.Errorf("hash algorithm none should yield nil MetaHash, got %x", r.Validated.MetaHash)
	}
}

func TestPoolFetcherPerPoolTimeout(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(500 * time.Millisecond):
		case <-release:
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	defer close(release)

	pf := NewPoolFetcher(&http.Client{}, poolTestValidation(1024), 3, nil)
	pf.SetTimeout(2 * time.Second)
	r := pf.FetchWithOptions(context.Background(), WorkItem{URL: srv.URL}, PoolFetchOptions{Timeout: 20 * time.Millisecond})
	if r.Succeeded() {
		t.Fatal("expected timeout failure")
	}
	if r.Err == nil {
		t.Fatal("expected non-nil error")
	}
}

func TestPoolFetcherPersistsPMRIDOnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not found", http.StatusNotFound)
	}))
	defer srv.Close()

	sink := &fakeErrorSink{}
	pf := NewPoolFetcher(&http.Client{}, poolTestValidation(1024), 3, nil)
	pf.Errors = sink
	w := WorkItem{PoolID: 10, PoolUpdateID: 20, PMRID: 987654, URL: srv.URL, Bech32: "pool1test"}
	if r := pf.Fetch(context.Background(), w); r.Succeeded() {
		t.Fatal("expected 404 failure")
	}
	if len(sink.errs) != 1 {
		t.Fatalf("got %d error rows, want 1", len(sink.errs))
	}
	if sink.errs[0].PMRID != 987654 {
		t.Errorf("persisted pmr_id = %d, want 987654", sink.errs[0].PMRID)
	}
}

func TestBeginCycleResetsHashMismatchDedup(t *testing.T) {
	pf := NewPoolFetcher(&http.Client{}, poolTestValidation(1024), 3, nil)
	w := WorkItem{PoolID: 1}
	if !pf.shouldLogMismatch(w) {
		t.Fatal("expected first mismatch to log")
	}
	if pf.shouldLogMismatch(w) {
		t.Fatal("expected duplicate mismatch to be suppressed")
	}
	pf.BeginCycle()
	if !pf.shouldLogMismatch(w) {
		t.Fatal("expected mismatch to log again in next cycle")
	}
}

func TestPoolFetcherPersistsErrorWithCanceledContext(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not found", http.StatusNotFound)
	}))
	defer srv.Close()
	sink := &fakeErrorSink{}
	pf := NewPoolFetcher(&http.Client{}, poolTestValidation(1024), 3, nil)
	pf.Errors = sink
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = pf.Fetch(ctx, WorkItem{PoolID: 1, PMRID: 5, URL: srv.URL})
	if len(sink.errs) != 1 {
		t.Fatalf("expected error row even with canceled request context, got %d", len(sink.errs))
	}
}
