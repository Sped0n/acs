package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
)

// The empty-isolation fixture is from Forgejo Runner 13's artifactcache tests.
func runnerHeaders(repo, isolation string) http.Header {
	h := http.Header{}
	h.Set("Forgejo-Cache-Repo", repo)
	h.Set("Forgejo-Cache-WriteIsolationKey", isolation)
	h.Set("Forgejo-Cache-RunNumber", "1")
	h.Set("Forgejo-Cache-Timestamp", "0")
	h.Set("Forgejo-Cache-Host", "http://runner:8089")
	h.Set("Forgejo-Cache-RunId", "abc123")
	mac := hmac.New(sha256.New, []byte("secret"))
	_, _ = io.WriteString(mac, repo+">1>0>"+isolation)
	h.Set("Forgejo-Cache-MAC", hex.EncodeToString(mac.Sum(nil)))
	return h
}

type client struct {
	handler http.Handler
	header  http.Header
}

func (c client) request(t *testing.T, method, path, body string, want int, headers ...string) string {
	t.Helper()
	r := httptest.NewRequest(method, api+path, strings.NewReader(body))
	r.Header = c.header.Clone()
	for i := 0; i < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	c.handler.ServeHTTP(w, r)
	if w.Code != want {
		t.Fatalf("%s %s: got %d %q, want %d", method, path, w.Code, w.Body, want)
	}
	return w.Body.String()
}

func (c client) reserve(t *testing.T, key string) string {
	t.Helper()
	body := c.request(t, "POST", "/caches", fmt.Sprintf(`{"key":%q,"version":"v"}`, key), 200)
	var resp struct{ CacheID int64 }
	if err := json.Unmarshal([]byte(body), &resp); err != nil || resp.CacheID <= 0 {
		t.Fatalf("invalid reservation: %s", body)
	}
	return strconv.FormatInt(resp.CacheID, 10)
}

func (c client) save(t *testing.T, key, data string) string {
	t.Helper()
	id := c.reserve(t, key)
	c.request(t, "PATCH", "/caches/"+id, data, 200, "Content-Range", fmt.Sprintf("bytes 0-%d/*", len(data)-1))
	c.request(t, "POST", "/caches/"+id, fmt.Sprintf(`{"size":%d}`, len(data)), 200)
	return id
}

func (c client) wantHit(t *testing.T, keys, key, id string) {
	t.Helper()
	body := c.request(t, "GET", "/cache?version=v&keys="+keys, "", 200)
	var hit struct{ CacheKey, ArchiveLocation string }
	if err := json.Unmarshal([]byte(body), &hit); err != nil || hit.CacheKey != key || hit.ArchiveLocation != "http://runner:8089/abc123"+api+"/artifacts/"+id {
		t.Fatalf("unexpected lookup for %s: %s", keys, body)
	}
}

func testStore(t *testing.T, dir string, limit int64) *store {
	t.Helper()
	s, err := openStore(dir, limit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.close() })
	return s
}

func TestPublishAndRecover(t *testing.T) {
	dir := t.TempDir()
	header := runnerHeaders("testuser/repo", "")
	header.Set("Forgejo-Cache-MAC", "bc2e9167f9e310baebcead390937264e4c0b21d2fdd49f5b9470d54406099360")
	var id string
	t.Run("upload", func(t *testing.T) {
		s := testStore(t, dir, 10)
		if second, err := openStore(dir, 10); err == nil {
			_ = second.close()
			t.Fatal("two servers opened the same cache directory")
		}
		c := client{cacheHandler(s, []byte("secret")), header}
		id = c.reserve(t, "Build")
		path := "/caches/" + id
		c.request(t, "PATCH", path, "def", 200, "Content-Range", "bytes 3-5/*")
		c.request(t, "POST", path, `{"size":6}`, 400) // gap
		c.request(t, "PATCH", path, "AB", 400, "Content-Range", "bytes 2-3/*")
		c.request(t, "PATCH", path, "ab", 400, "Content-Range", "bytes 0-2/*")
		c.request(t, "GET", "/cache?version=v&keys=build", "", 204)
		c.request(t, "GET", "/artifacts/"+id, "", 404)
		c.request(t, "PATCH", path, "abc", 200, "Content-Range", "bytes 0-2/*")
		c.request(t, "PATCH", path, "def", 200, "Content-Range", "bytes 3-5/*")
		c.request(t, "POST", path, `{"size":6}`, 200)
		c.request(t, "POST", path, `{"size":6}`, 200)
		c.request(t, "PATCH", path, "abc", 409, "Content-Range", "bytes 0-2/*")
		c.request(t, "POST", "/caches", `{"key":"BUILD","version":"v"}`, 409)
		pending := c.reserve(t, "partial")
		c.request(t, "PATCH", "/caches/"+pending, "1234", 200, "Content-Range", "bytes 0-3/*")
	})
	s := testStore(t, dir, 6)
	c := client{cacheHandler(s, []byte("secret")), header}
	c.wantHit(t, "BUILD", "build", id)
	if got := c.request(t, "GET", "/artifacts/"+id, "", 206, "Range", "bytes=2-4"); got != "cde" {
		t.Fatalf("restored archive range: %q", got)
	}
	c.reserve(t, "partial") // an interrupted upload does not block a retry
}

func TestRestorePrefixIsLiteral(t *testing.T) {
	c := client{cacheHandler(testStore(t, t.TempDir(), 8), []byte("secret")), runnerHeaders("org/repo", "")}
	const prefix = "go_%[*]-λ"
	id := c.save(t, prefix+"界", "a")
	c.save(t, "go-else", "b")
	c.wantHit(t, url.QueryEscape(prefix), prefix+"界", id)
	c.request(t, "GET", "/cache?version=v&keys="+url.QueryEscape("go%"), "", 204)
}

func TestRestoreLimits(t *testing.T) {
	s := testStore(t, t.TempDir(), 8)
	owner := scope{Repo: "org/repo"}
	c := client{cacheHandler(s, []byte("secret")), runnerHeaders(owner.Repo, "")}
	id := c.save(t, "found", "x")
	keys := strings.Repeat("miss,", 9) + "found"
	c.wantHit(t, keys, "found", id)
	c.request(t, "GET", "/cache?version=v&keys="+keys+",extra", "", 400)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := s.lookup(ctx, owner, []string{"found"}, "v"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lookup: %v", err)
	}
}

func TestEmptyCommit(t *testing.T) {
	c := client{cacheHandler(testStore(t, t.TempDir(), 4), []byte("secret")), runnerHeaders("org/repo", "")}
	path := "/caches/" + c.reserve(t, "key")
	c.request(t, "POST", path, "", 400)
	c.request(t, "POST", path, `{"size":0}`, 400)
	c.request(t, "GET", "/cache?version=v&keys=key", "", 204)
	c.request(t, "PATCH", path, "a", 200, "Content-Range", "bytes 0-0/*")
	server := httptest.NewServer(c.handler)
	t.Cleanup(server.Close)
	for _, tc := range []struct {
		body   string
		status int
	}{{"{", 400}, {"", 200}} {
		r, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+api+path, io.NopCloser(strings.NewReader(tc.body)))
		if err != nil {
			t.Fatal(err)
		}
		r.TransferEncoding = []string{"chunked"}
		r.Header = c.header.Clone()
		resp, err := server.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.status {
			t.Fatalf("chunked commit %q: got %d, want %d", tc.body, resp.StatusCode, tc.status)
		}
	}
}

func TestRunnerScopeAndRestoreKeys(t *testing.T) {
	h := cacheHandler(testStore(t, t.TempDir(), 30), []byte("secret"))
	base := client{h, runnerHeaders("org/repo", "")}
	pr := client{h, runnerHeaders("org/repo", "refs/pull/1")}
	otherPR := client{h, runnerHeaders("org/repo", "refs/pull/2")}
	otherRepo := client{h, runnerHeaders("org/other", "")}
	base.request(t, "POST", "/caches", `{"key":"x"}`, 403, "Forgejo-Cache-Repo", "org/other")
	pr.request(t, "POST", "/caches", `{"key":"x"}`, 403, "Forgejo-Cache-WriteIsolationKey", "")
	id := base.reserve(t, "go-")
	pr.request(t, "POST", "/caches/"+id, `{"size":0}`, 404)
	base.request(t, "PATCH", "/caches/"+id, "a", 200, "Content-Range", "bytes 0-0/*")
	base.request(t, "POST", "/caches/"+id, `{"size":1}`, 200)
	pr.wantHit(t, "go-", "go-", id)
	pr.request(t, "GET", "/artifacts/"+id, "", 200)
	base.save(t, "go-linux", "b")
	newest := base.save(t, "go-darwin", "c")
	base.wantHit(t, "missing,go", "go-darwin", newest)
	base.wantHit(t, "go-", "go-", id)
	isolated := pr.save(t, "go-pr", "d")
	pr.wantHit(t, "go-", "go-pr", isolated)
	otherPR.wantHit(t, "go-", "go-", id)
	base.request(t, "GET", "/artifacts/"+isolated, "", 404)
	otherPR.request(t, "GET", "/artifacts/"+isolated, "", 404)
	otherRepo.request(t, "GET", "/cache?keys=go&version=v", "", 204)
	otherRepo.request(t, "GET", "/artifacts/"+id, "", 404)
	base.request(t, "GET", "/cache?keys=go&version=other", "", 204)
}
