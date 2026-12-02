package main

import (
	"database/sql"
	"errors"
	"io"
	"os"
	"sync"
	"time"
)

var (
	errMissing  = errors.New("cache not found")
	errConflict = errors.New("cache already reserved or committed")
	errRange    = errors.New("invalid or incomplete upload")
	errTooLarge = errors.New("archive exceeds cache size limit")
	errFull     = errors.New("cache space is in use")
)

type scope struct {
	Repo      string
	Isolation string
}

type cacheKey struct {
	scope
	Key     string
	Version string
}

// The directory lock excludes other processes. mu serializes metadata and
// budget changes; archive transfers run outside it on pinned, disjoint ranges.
type store struct {
	activity    activity
	mu          sync.Mutex
	dir         *os.File
	db          *sql.DB
	uploads     map[int64]*upload
	readers     map[int64]int
	garbage     map[int64]int64 // unindexed files whose removal must be retried
	limit, used int64
	admitted    int64 // declared sizes plus charges for unsized uploads
}

func (s *store) reserve(key cacheKey, run string, expected int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for id, u := range s.uploads {
		if now.Sub(u.usedAt) > time.Hour && !u.busy() {
			if err := s.remove(id, u.charged); err != nil {
				return 0, err
			}
		}
	}
	if expected > s.limit-s.admitted {
		return 0, errFull
	}
	var id int64
	err := s.db.QueryRow(`INSERT INTO entries(repo, isolation, version, key, run, accessed)
		VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(repo, isolation, version, key) DO NOTHING RETURNING id`,
		key.Repo, key.Isolation, key.Version, key.Key, run, now.UnixNano()).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, errConflict
	}
	if err != nil {
		return 0, err
	}
	f, err := os.OpenFile(s.archivePath(id), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		_, deleteErr := s.db.Exec(`DELETE FROM entries WHERE id = ?`, id)
		return 0, errors.Join(err, deleteErr)
	}
	if err := f.Close(); err != nil {
		return 0, errors.Join(err, s.remove(id, 0))
	}
	s.uploads[id] = &upload{expected: expected, usedAt: now, writes: make(map[span]chunkWrite)}
	s.admitted += expected
	return id, nil
}

func (s *store) ownedSize(id int64, j job) (sql.NullInt64, error) {
	var size sql.NullInt64
	err := s.db.QueryRow(`SELECT size FROM entries WHERE id = ? AND repo = ? AND isolation = ? AND run = ?`,
		id, j.Repo, j.Isolation, j.run).Scan(&size)
	if errors.Is(err, sql.ErrNoRows) {
		err = errMissing
	}
	return size, err
}

func (s *store) beginChunk(id int64, j job, part span) (*upload, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	size, err := s.ownedSize(id, j)
	if err != nil {
		return nil, err
	}
	if size.Valid {
		return nil, errConflict
	}
	u := s.uploads[id]
	if u == nil { // reservation whose file could not be created
		return nil, errMissing
	}
	if u.expected > 0 && part.end > u.expected {
		return nil, errRange
	}
	if part.end > s.limit {
		return nil, errTooLarge
	}
	extra, complete, err := u.plan(part)
	if err != nil || complete {
		return nil, err
	}
	if u.expected == 0 && extra > s.limit-s.admitted {
		return nil, errFull
	}
	if err := s.makeRoom(extra); err != nil {
		return nil, err
	}
	s.charge(u, extra)
	u.writes[part] = chunkWrite{retained: u.writes[part].retained, active: true}
	return u, nil
}

func (s *store) charge(u *upload, delta int64) {
	u.charged += delta
	s.used += delta
	if u.expected == 0 {
		s.admitted += delta
	}
}

func (s *store) upload(id int64, j job, part span, body io.Reader) (err error) {
	u, err := s.beginChunk(id, j, part)
	if err != nil || u == nil {
		return err
	}
	var written int64
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		u.usedAt = time.Now()
		retained := max(written, u.writes[part].retained)
		delete(u.writes, part)
		if err == nil {
			u.cover(part)
		} else {
			s.charge(u, retained-(part.end-part.start))
			if retained > 0 {
				u.writes[part] = chunkWrite{retained: retained}
			}
		}
	}()
	f, err := os.OpenFile(s.archivePath(id), os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	written, err = io.CopyN(io.NewOffsetWriter(f, part.start), body, part.end-part.start)
	closeErr := f.Close()
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return errRange
	}
	if err != nil {
		return err
	}
	var tail [1]byte
	if _, err := io.ReadFull(body, tail[:]); err != io.EOF {
		return errRange
	}
	return closeErr
}

func (s *store) commit(id int64, j job, size *int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	stored, err := s.ownedSize(id, j)
	if err != nil {
		return err
	}
	if stored.Valid { // retry of a completed commit
		if size != nil && *size != stored.Int64 {
			return errRange
		}
		return nil
	}
	u := s.uploads[id]
	if u == nil {
		return errMissing
	}
	if len(u.writes) != 0 || len(u.covered) != 1 || u.covered[0].start != 0 {
		return errRange
	}
	end := u.covered[0].end
	if (size != nil && *size != end) || (u.expected > 0 && u.expected != end) {
		return errRange
	}
	// Make the bytes and directory entry durable before making the row visible.
	f, err := os.OpenFile(s.archivePath(id), os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	if err := errors.Join(f.Sync(), f.Close(), s.dir.Sync()); err != nil {
		return err
	}
	if _, err := s.db.Exec(`UPDATE entries SET size = ?, accessed = ? WHERE id = ?`, end, time.Now().UnixNano(), id); err != nil {
		return err
	}
	s.admitted -= end
	delete(s.uploads, id)
	return nil
}

func (s *store) openArchive(id int64, owner scope) (*os.File, func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.db.QueryRow(`UPDATE entries SET accessed = ? WHERE id = ? AND size IS NOT NULL
		AND repo = ? AND (isolation = '' OR isolation = ?) RETURNING id`, time.Now().UnixNano(), id, owner.Repo, owner.Isolation).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, errMissing
	}
	if err != nil {
		return nil, nil, err
	}
	f, err := os.Open(s.archivePath(id))
	if err != nil {
		return nil, nil, err
	}
	s.readers[id]++
	return f, func() {
		_ = f.Close()
		s.mu.Lock()
		defer s.mu.Unlock()
		s.readers[id]--
		if s.readers[id] == 0 {
			delete(s.readers, id)
		}
	}, nil
}
