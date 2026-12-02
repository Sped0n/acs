package main

import (
	"encoding/json"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func operatorRequest(t *testing.T, s *store, method, path string, status int, result any) {
	t.Helper()
	w := httptest.NewRecorder()
	s.operatorHandler().ServeHTTP(w, httptest.NewRequest(method, path, nil))
	if w.Code != status {
		t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body)
	}
	if result != nil {
		if err := json.Unmarshal(w.Body.Bytes(), result); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOperatorStatsAndClear(t *testing.T) {
	s := testStore(t, t.TempDir(), 6)
	owner := scope{Repo: "org/repo"}
	c := client{cacheHandler(s, []byte("secret")), runnerHeaders(owner.Repo, "")}
	old := c.save(t, "old", "ab")
	newer := c.save(t, "new", "cd")
	c.wantHit(t, "fallback,old", "old", old)
	c.request(t, "GET", "/cache?version=v&keys=miss,other", "", 204)
	c.request(t, "GET", "/cache?version=v&keys=old", "", 400, "Forgejo-Cache-Host", "!")
	c.request(t, "POST", "/caches", `{"key":"too-large","cacheSize":7}`, 413)
	var snap stats
	operatorRequest(t, s, "GET", "/v1/stats", 200, &snap)
	if snap.LimitBytes != 6 || snap.UsedBytes != 4 || snap.LookupHits != 1 || snap.LookupMisses != 1 || snap.StorageRejections != 0 {
		t.Fatal(snap)
	}

	id := c.reserve(t, "writing")
	n, _ := strconv.ParseInt(id, 10, 64)
	r, w := io.Pipe()
	defer func() { _ = w.Close() }()
	done := make(chan error, 1)
	go func() { done <- s.upload(n, job{owner, "1"}, span{0, 3}, r) }()
	if _, err := w.Write([]byte("1")); err != nil {
		t.Fatal(err)
	}
	operatorRequest(t, s, "GET", "/v1/stats", 200, &snap)
	if snap.EvictedArchives != 1 || snap.EvictedBytes != 2 || snap.UsedBytes != 5 || snap.PendingUploads != 1 {
		t.Fatal(snap)
	}
	c.request(t, "GET", "/artifacts/"+newer, "", 404) // stats did not touch the LRU
	operatorRequest(t, s, "POST", "/v1/clear", 409, nil)
	c.request(t, "GET", "/artifacts/"+old, "", 200)
	c.request(t, "POST", "/caches", `{"key":"competing","cacheSize":4}`, 507)
	if _, err := w.Write([]byte("23")); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	archiveID, _ := strconv.ParseInt(old, 10, 64)
	_, release, err := s.openArchive(archiveID, owner)
	if err != nil {
		t.Fatal(err)
	}
	operatorRequest(t, s, "POST", "/v1/clear", 409, nil)
	release()
	var result clearResult
	operatorRequest(t, s, "POST", "/v1/clear", 200, &result)
	if result.ClearedArchives != 1 || result.FreedBytes != 5 {
		t.Fatal(result)
	}
	operatorRequest(t, s, "GET", "/v1/stats", 200, &snap)
	if snap.UsedBytes != 0 || snap.PendingUploads != 0 || snap.StorageRejections != 1 || snap.EvictedArchives != 1 || snap.LookupHits != 1 || snap.LookupMisses != 1 {
		t.Fatal(snap)
	}
	c.request(t, "GET", "/artifacts/"+old, "", 404)
	c.request(t, "POST", "/caches/"+id, "", 404)
}

func TestOperatorCleanupFailure(t *testing.T) {
	s := testStore(t, t.TempDir(), 4)
	c := client{cacheHandler(s, []byte("secret")), runnerHeaders("org/repo", "")}
	id, _ := strconv.ParseInt(c.save(t, "old", "abcd"), 10, 64)
	path := s.archivePath(id)
	// A nonempty directory makes unlink fail even when the test runs as root.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "block"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	newID := c.reserve(t, "new")
	c.request(t, "PATCH", "/caches/"+newID, "x", 500, "Content-Range", "bytes 0-0/*")
	snap := s.snapshot()
	if snap.EvictedArchives != 1 || snap.EvictedBytes != 4 || snap.UsedBytes != 4 {
		t.Fatal(snap)
	}
	var result clearResult
	operatorRequest(t, s, "POST", "/v1/clear", 500, &result)
	if result != (clearResult{}) || s.snapshot().UsedBytes != 4 {
		t.Fatal(result)
	}
	if err := os.Remove(filepath.Join(path, "block")); err != nil {
		t.Fatal(err)
	}
	operatorRequest(t, s, "POST", "/v1/clear", 200, &result)
	if result.FreedBytes != 4 || result.ClearedArchives != 0 {
		t.Fatal(result)
	}
}

func TestOperatorSocketRefusesOccupiedPaths(t *testing.T) {
	dir, err := os.MkdirTemp("", "acs-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "stats.sock")
	if err = os.WriteFile(path, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = listenOperator(path); err == nil {
		t.Fatal("replaced regular file")
	}
	if data, readErr := os.ReadFile(path); readErr != nil || string(data) != "keep" {
		t.Fatalf("regular file: %q %v", data, readErr)
	}
	if err = os.Remove(path); err != nil {
		t.Fatal(err)
	}
	ln, err := listenOperator(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	if _, err = listenOperator(path); err == nil || !strings.Contains(err.Error(), "already in use") {
		t.Fatalf("live socket: %v", err)
	}
}
