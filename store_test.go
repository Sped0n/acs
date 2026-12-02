package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"testing"
)

func TestBudgetWithConcurrentTransfers(t *testing.T) {
	s := testStore(t, t.TempDir(), 8)
	owner := scope{Repo: "org/repo"}
	c := client{cacheHandler(s, []byte("secret")), runnerHeaders(owner.Repo, "")}
	oldest := c.save(t, "oldest", "aa")
	newer := c.save(t, "newer", "bb")
	pinned := c.save(t, "pinned", "cc")
	pinnedID, _ := strconv.ParseInt(pinned, 10, 64)
	file, release, err := s.openArchive(pinnedID, owner)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	c.wantHit(t, "oldest", "oldest", oldest) // newer is now the LRU entry

	id := c.reserve(t, "large")
	path := "/caches/" + id
	c.request(t, "PATCH", path, "d", 413, "Content-Range", "bytes 8-8/*")
	c.request(t, "POST", "/caches", `{"key":"too-large","cacheSize":9}`, 413)
	c.request(t, "GET", "/artifacts/"+newer, "", 200)
	c.wantHit(t, "oldest", "oldest", oldest)

	n, _ := strconv.ParseInt(id, 10, 64)
	r, w := io.Pipe()
	defer func() { _ = w.Close() }()
	done := make(chan error, 1)
	go func() { done <- s.upload(n, job{owner, "1"}, span{2, 4}, r) }()
	if _, err := w.Write([]byte("c")); err != nil {
		t.Fatal(err)
	}
	// Only the streaming range is charged, not the gap before it.
	c.wantHit(t, "newer", "newer", newer)
	c.wantHit(t, "oldest", "oldest", oldest)
	c.request(t, "PATCH", path, "ab", 200, "Content-Range", "bytes 0-1/*")
	c.request(t, "GET", "/cache?version=v&keys=newer", "", 204)
	c.request(t, "POST", path, `{"size":4}`, 400)
	c.request(t, "PATCH", path, "efgh", 507, "Content-Range", "bytes 4-7/*")
	c.wantHit(t, "oldest", "oldest", oldest) // no collateral eviction on failure
	if _, err := w.Write([]byte("d")); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	c.request(t, "POST", path, `{"size":4}`, 200)
	if got := c.request(t, "GET", "/artifacts/"+id, "", 200); got != "abcd" {
		t.Fatalf("interleaved upload: %q", got)
	}
	if data, err := io.ReadAll(file); err != nil || string(data) != "cc" {
		t.Fatalf("pinned archive: %q, %v", data, err)
	}
}

func TestRecoveryPreservesRecencyWithMissingArchive(t *testing.T) {
	dir := t.TempDir()
	h := runnerHeaders("org/repo", "")
	var oldest string
	t.Run("before restart", func(t *testing.T) {
		s := testStore(t, dir, 8)
		c := client{cacheHandler(s, []byte("secret")), h}
		oldest = c.save(t, "old", "aaa")
		c.save(t, "new", "bbb")
		gone := c.save(t, "gone", "cc")
		c.wantHit(t, "old", "old", oldest)
		// Also tolerate a missing archive created by an older server.
		id, err := strconv.ParseInt(gone, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(s.archivePath(id)); err != nil {
			t.Fatal(err)
		}
	})
	// Lower the limit on restart. The most recently accessed entry must win,
	// even though it was created first. The missing archive costs no space.
	s := testStore(t, dir, 3)
	if got := s.snapshot(); got.UsedBytes != 3 || got.EvictedArchives != 0 || got.EvictedBytes != 0 {
		t.Fatalf("after startup trimming: %+v", got)
	}
	c := client{cacheHandler(s, []byte("secret")), h}
	c.wantHit(t, "old", "old", oldest)
	c.request(t, "GET", "/cache?keys=new&version=v", "", 204)
	c.request(t, "GET", "/cache?keys=gone&version=v", "", 204)
	c.reserve(t, "gone")
}

func TestSizedUploadAdmission(t *testing.T) {
	s := testStore(t, t.TempDir(), 8)
	owner := scope{Repo: "org/repo"}
	c := client{cacheHandler(s, []byte("secret")), runnerHeaders(owner.Repo, "")}
	saved := c.save(t, "saved", "12345678")
	id, err := s.reserve(cacheKey{scope: owner, Key: "first"}, "1", 6)
	if err != nil {
		t.Fatal(err)
	}
	c.request(t, "POST", "/caches", `{"key":"second","cacheSize":6}`, 507)
	c.wantHit(t, "saved", "saved", saved) // admission alone never evicts
	path := "/caches/" + strconv.FormatInt(id, 10)
	c.request(t, "PATCH", path, "1234", 200, "Content-Range", "bytes 0-3/*")
	other := "/caches/" + c.reserve(t, "unsized")
	c.request(t, "PATCH", other, "abc", 507, "Content-Range", "bytes 0-2/*")
	c.request(t, "PATCH", other, "ab", 200, "Content-Range", "bytes 0-1/*")
	c.request(t, "PATCH", path, "56", 200, "Content-Range", "bytes 4-5/*")
	c.request(t, "POST", path, "", 200)
	c.request(t, "POST", "/caches", `{"key":"second","cacheSize":6}`, 200)
}

func TestFragmentLimitAllowsFillingGaps(t *testing.T) {
	s := testStore(t, t.TempDir(), 2*maxUploadRanges+1)
	c := client{cacheHandler(s, []byte("secret")), runnerHeaders("org/repo", "")}
	path := "/caches/" + c.reserve(t, "fragmented")
	patch := func(offset, want int) {
		t.Helper()
		c.request(t, "PATCH", path, "a", want, "Content-Range", fmt.Sprintf("bytes %d-%d/*", offset, offset))
	}
	for i := range maxUploadRanges {
		patch(2*i, 200)
	}
	patch(2*maxUploadRanges, 400)
	for i := range maxUploadRanges {
		patch(2*i+1, 200)
	}
	patch(2*maxUploadRanges, 200)
	patch(2, 200) // retry inside merged coverage
	c.request(t, "POST", path, "", 200)
}

func TestDamagedArchivesDoNotPreventRestart(t *testing.T) {
	dir := t.TempDir()
	h := runnerHeaders("org/repo", "")
	var healthy, orphan string
	t.Run("before restart", func(t *testing.T) {
		s := testStore(t, dir, 16)
		c := client{cacheHandler(s, []byte("secret")), h}
		healthy = c.save(t, "good", "ok")
		for _, key := range []string{"truncated", "empty", "orphan"} {
			id, err := strconv.ParseInt(c.save(t, key, "abc"), 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			path := s.archivePath(id)
			switch key {
			case "truncated":
				err = os.Truncate(path, 1)
			case "empty": // zero-byte hit published by an older server
				if err = os.Truncate(path, 0); err == nil {
					_, err = s.db.Exec("UPDATE entries SET size=0 WHERE id=?", id)
				}
			case "orphan": // interruption after unpublishing, before unlink
				orphan = path
				_, err = s.db.Exec("DELETE FROM entries WHERE id=?", id)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
	})
	c := client{cacheHandler(testStore(t, dir, 2), []byte("secret")), h}
	c.wantHit(t, "good", "good", healthy)
	for _, key := range []string{"truncated", "empty", "orphan"} {
		c.request(t, "GET", "/cache?version=v&keys="+key, "", 204)
		c.reserve(t, key)
	}
	if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("orphan remains: %v", err)
	}
}

func TestEvictionFailureKeepsArchiveReadable(t *testing.T) {
	s := testStore(t, t.TempDir(), 2)
	c := client{cacheHandler(s, []byte("secret")), runnerHeaders("org/repo", "")}
	old := c.save(t, "old", "ab")
	path := "/caches/" + c.reserve(t, "new")
	if _, err := s.db.Exec(`CREATE TRIGGER block_delete BEFORE DELETE ON entries BEGIN SELECT RAISE(FAIL, 'busy'); END`); err != nil {
		t.Fatal(err)
	}
	c.request(t, "PATCH", path, "xy", 500, "Content-Range", "bytes 0-1/*")
	c.wantHit(t, "old", "old", old)
	if got := c.request(t, "GET", "/artifacts/"+old, "", 200); got != "ab" {
		t.Fatalf("archive: %q", got)
	}
	if _, err := s.db.Exec("DROP TRIGGER block_delete"); err != nil {
		t.Fatal(err)
	}
	c.request(t, "PATCH", path, "xy", 200, "Content-Range", "bytes 0-1/*")
	c.request(t, "GET", "/cache?version=v&keys=old", "", 204)
	c.reserve(t, "old")
}

func TestInterruptedChunkCanBeRetried(t *testing.T) {
	s := testStore(t, t.TempDir(), 4)
	key := cacheKey{scope: scope{Repo: "org/repo"}, Key: "key"}
	id, err := s.reserve(key, "1", 0)
	if err != nil {
		t.Fatal(err)
	}
	c := client{cacheHandler(s, []byte("secret")), runnerHeaders(key.Repo, "")}
	path := "/caches/" + strconv.FormatInt(id, 10)
	r, w := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- s.upload(id, job{key.scope, "1"}, span{0, 4}, r) }()
	if _, err := w.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	if err := <-done; !errors.Is(err, errRange) {
		t.Fatalf("short upload: %v", err)
	}
	c.request(t, "POST", path, "", 400)
	// One byte remains on disk. Three are available to another upload.
	other := "/caches/" + c.reserve(t, "other")
	c.request(t, "PATCH", other, "abcd", 507, "Content-Range", "bytes 0-3/*")
	c.request(t, "PATCH", other, "abc", 200, "Content-Range", "bytes 0-2/*")
	c.request(t, "POST", other, "", 200)
	c.request(t, "PATCH", path, "data", 200, "Content-Range", "bytes 0-3/*")
	c.request(t, "POST", path, "", 200)
	if got := c.request(t, "GET", "/artifacts/"+strconv.FormatInt(id, 10), "", 200); got != "data" {
		t.Fatalf("retried upload: %q", got)
	}
}
