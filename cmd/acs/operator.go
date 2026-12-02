package main

import (
	"database/sql"
	"errors"
	"log"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

const defaultSocket = "/run/acs/stats.sock"

// All activity counts start after recovery and are protected by store.mu.
type activity struct {
	StartedAt         time.Time `json:"started_at"`
	LookupHits        uint64    `json:"lookup_hits"`
	LookupMisses      uint64    `json:"lookup_misses"`
	EvictedArchives   uint64    `json:"evicted_archives"`
	EvictedBytes      uint64    `json:"evicted_bytes"`
	StorageRejections uint64    `json:"storage_rejections"`
}

type stats struct {
	activity
	LimitBytes     int64 `json:"limit_bytes"`
	UsedBytes      int64 `json:"used_bytes"`
	PendingUploads int   `json:"pending_uploads"`
}

func (s *store) snapshot() stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return stats{s.activity, s.limit, s.used, len(s.uploads)}
}

type clearResult struct {
	ClearedArchives int   `json:"cleared_archives"`
	FreedBytes      int64 `json:"freed_bytes"`
}

var errActive = errors.New("a cache transfer is active; nothing was cleared")

func (s *store) clearCache() (clearResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.readers) != 0 {
		return clearResult{}, errActive
	}
	for _, u := range s.uploads {
		if u.busy() {
			return clearResult{}, errActive
		}
	}

	// Delete the index in one transaction. Until it commits, the archives and
	// reservations remain usable. Never scan the cache directory to clear it.
	tx, err := s.db.Begin()
	if err != nil {
		return clearResult{}, err
	}
	defer func() { _ = tx.Rollback() }()
	rows, err := tx.Query(`DELETE FROM entries RETURNING id, size`)
	if err != nil {
		return clearResult{}, err
	}
	files := map[int64]int64{}
	var result clearResult
	for rows.Next() {
		var id int64
		var size sql.NullInt64
		if err = rows.Scan(&id, &size); err != nil {
			return clearResult{}, errors.Join(err, rows.Close())
		}
		files[id] = size.Int64
		if size.Valid {
			result.ClearedArchives++
		} else if u := s.uploads[id]; u != nil {
			files[id] = u.charged
		}
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return clearResult{}, err
	}
	if err = tx.Commit(); err != nil {
		return clearResult{}, err
	}
	clear(s.uploads)
	s.admitted = 0
	maps.Copy(s.garbage, files)
	before := s.used
	var firstErr error
	for id := range s.garbage {
		if err = s.unlink(id); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	result.FreedBytes = before - s.used
	return result, firstErr
}

func (s *store) operatorHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/stats", func(w http.ResponseWriter, _ *http.Request) {
		_ = reply(w, s.snapshot())
	})
	mux.HandleFunc("POST /v1/clear", func(w http.ResponseWriter, _ *http.Request) {
		result, err := s.clearCache()
		if errors.Is(err, errActive) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		if err != nil {
			log.Printf("clear cache: %v", err)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
		}
		_ = reply(w, result)
	})
	return mux
}

func listenOperator(path string) (net.Listener, error) {
	if !filepath.IsAbs(path) {
		return nil, errors.New("stats socket path must be absolute")
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	defer func() { _ = dir.Close() }()
	info, err := dir.Stat()
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm() != 0o700 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return nil, errors.New("stats socket requires a private directory owned by the daemon (0700)")
	}
	// Serialize stale-socket replacement even for daemons with different stores.
	if err = syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, err
	}
	info, err = os.Lstat(path)
	switch {
	case err == nil:
		if info.Mode()&os.ModeSocket == 0 {
			return nil, errors.New("stats socket path exists and is not a socket")
		}
		conn, dialErr := net.DialTimeout("unix", path, time.Second)
		if dialErr == nil {
			_ = conn.Close()
			return nil, errors.New("stats socket is already in use")
		}
		if !errors.Is(dialErr, syscall.ECONNREFUSED) {
			return nil, dialErr
		}
		if err = os.Remove(path); err != nil {
			return nil, err
		}
	case !errors.Is(err, os.ErrNotExist):
		return nil, err
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err = os.Chmod(path, 0o600); err != nil {
		return nil, errors.Join(err, ln.Close())
	}
	return ln, nil
}
