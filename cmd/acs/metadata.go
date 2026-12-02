package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	_ "modernc.org/sqlite"
)

// A NULL size is an unpublished reservation. The ID also records reservation
// order and must fit in a JavaScript number on the runner's wire protocol.
const schema = `
PRAGMA journal_mode = WAL;
CREATE TABLE IF NOT EXISTS entries (
  id INTEGER PRIMARY KEY AUTOINCREMENT CHECK (id BETWEEN 1 AND 9007199254740991),
  repo TEXT NOT NULL,
  isolation TEXT NOT NULL,
  version TEXT NOT NULL,
  key TEXT NOT NULL,
  run TEXT NOT NULL,
  size INTEGER CHECK (size >= 0),
  accessed INTEGER NOT NULL,
  UNIQUE (repo, isolation, version, key)
) STRICT;
CREATE INDEX IF NOT EXISTS entries_lru ON entries(accessed, id) WHERE size > 0;`

func openStore(root string, limit int64) (*store, error) {
	if limit <= 0 {
		return nil, errors.New("cache size must be positive")
	}
	started := time.Now().UTC()
	path, err := filepath.Abs(filepath.Join(root, "acs-v2"))
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(path, 0o700); err != nil {
		return nil, err
	}
	dir, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("lock cache directory: %w", err), dir.Close())
	}
	u := url.URL{Scheme: "file", Path: filepath.Join(path, "metadata.db"), RawQuery: "_pragma=synchronous(FULL)"}
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, errors.Join(err, dir.Close())
	}
	db.SetMaxOpenConns(1)
	s := &store{dir: dir, db: db, limit: limit, uploads: make(map[int64]*upload), readers: make(map[int64]int), garbage: make(map[int64]int64)}
	if _, err := db.Exec(schema); err != nil {
		return nil, errors.Join(err, s.close())
	}
	if err := s.recover(); err != nil {
		return nil, errors.Join(err, s.close())
	}
	s.activity = activity{StartedAt: started} // startup trimming is not a workflow eviction
	return s, nil
}

func (s *store) close() error { return errors.Join(s.db.Close(), s.dir.Close()) }

func (s *store) archivePath(id int64) string {
	return filepath.Join(s.dir.Name(), "archive-"+strconv.FormatInt(id, 10))
}

// SQLite decides which files are visible. An interrupted deletion may leave
// an archive file without a row, but cannot leave a hit for an unlinked file.
func (s *store) recover() error {
	rows, err := s.db.Query(`SELECT id, size FROM entries`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	keep := make(map[int64]bool)
	var discard []int64
	for rows.Next() {
		var id int64
		var size sql.NullInt64
		if err := rows.Scan(&id, &size); err != nil {
			return err
		}
		if !size.Valid {
			discard = append(discard, id)
			continue
		}
		info, err := os.Lstat(s.archivePath(id))
		if errors.Is(err, os.ErrNotExist) {
			discard = append(discard, id)
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("archive %d is not a regular file", id)
		}
		if size.Int64 == 0 || info.Size() != size.Int64 {
			log.Printf("discarding archive %d: stored %d bytes, metadata says %d", id, info.Size(), size.Int64)
			discard = append(discard, id)
			continue
		}
		keep[id] = true
		s.used += size.Int64
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, id := range discard {
		if err := s.remove(id, 0); err != nil {
			return err
		}
	}
	files, readErr := s.dir.ReadDir(-1)
	if readErr != nil {
		return readErr
	}
	for _, file := range files {
		number, ok := strings.CutPrefix(file.Name(), "archive-")
		if !ok {
			continue
		}
		id, err := strconv.ParseInt(number, 10, 64)
		if err != nil || id < 1 || strconv.FormatInt(id, 10) != number || keep[id] {
			continue
		}
		if !file.Type().IsRegular() {
			return fmt.Errorf("orphan %s is not a regular file", file.Name())
		}
		if err = os.Remove(s.archivePath(id)); err != nil {
			return err
		}
	}
	return s.makeRoom(0)
}

func (s *store) remove(id, size int64) error {
	if err := s.forget(id, size); err != nil {
		return err
	}
	return s.unlink(id)
}

func (s *store) forget(id, size int64) error {
	if _, err := s.db.Exec(`DELETE FROM entries WHERE id = ?`, id); err != nil {
		return err
	}
	if u := s.uploads[id]; u != nil {
		s.admitted -= max(u.expected, u.charged)
		delete(s.uploads, id)
	}
	s.garbage[id] = size
	return nil
}

func (s *store) unlink(id int64) error {
	if err := os.Remove(s.archivePath(id)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	s.used -= s.garbage[id]
	delete(s.garbage, id)
	return nil
}

func (s *store) makeRoom(extra int64) error {
	for id := range s.garbage {
		if err := s.unlink(id); err != nil {
			return err
		}
	}
	need := extra - (s.limit - s.used)
	if need <= 0 {
		return nil
	}
	rows, err := s.db.Query(`SELECT id, size FROM entries WHERE size > 0 ORDER BY accessed, id`)
	if err != nil {
		return err
	}
	type candidate struct{ id, size int64 }
	var victims []candidate
	for need > 0 && rows.Next() {
		var c candidate
		if err := rows.Scan(&c.id, &c.size); err != nil {
			return errors.Join(err, rows.Close())
		}
		if s.readers[c.id] == 0 {
			victims = append(victims, c)
			need -= c.size
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	if need > 0 {
		return errFull
	}
	for _, c := range victims {
		if err := s.forget(c.id, c.size); err != nil {
			return err
		}
		s.activity.EvictedArchives++
		s.activity.EvictedBytes += uint64(c.size)
		if err := s.unlink(c.id); err != nil {
			return err
		}
	}
	return nil
}

func (s *store) lookup(ctx context.Context, owner scope, keys []string, version string) (int64, string, error) {
	for _, isolation := range []string{owner.Isolation, ""} {
		for _, key := range keys {
			var id int64
			var matched string
			// Keys are UTF-8. With SQLite's binary collation, appending 0xff
			// gives an exclusive upper bound for every key with this literal prefix.
			err := s.db.QueryRowContext(ctx, `UPDATE entries SET accessed = ? WHERE id = (
				SELECT id FROM entries WHERE repo = ? AND isolation = ? AND version = ?
				AND size IS NOT NULL AND key >= ? AND key < ?
				ORDER BY (key = ?) DESC, id DESC LIMIT 1
			) RETURNING id, key`, time.Now().UnixNano(), owner.Repo, isolation, version, key, key+"\xff", key).Scan(&id, &matched)
			if !errors.Is(err, sql.ErrNoRows) {
				return id, matched, err
			}
		}
		if isolation == "" {
			break
		}
	}
	return 0, "", nil
}
