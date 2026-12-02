package main

import (
	"slices"
	"sort"
	"time"
)

type span struct{ start, end int64 } // end is exclusive

// Keep a failed write's prefix charged until the client retries the same range.
type chunkWrite struct {
	retained int64
	active   bool
}

const maxUploadRanges = 256

type upload struct {
	expected int64 // capacity promised at reservation, or zero for an unsized upload
	charged  int64 // completed bytes, retained prefixes, and space for active writes
	usedAt   time.Time
	covered  []span // sorted, disjoint, and never adjacent
	writes   map[span]chunkWrite
}

func (u *upload) busy() bool {
	for _, w := range u.writes {
		if w.active {
			return true
		}
	}
	return false
}

// A retry inside completed coverage needs no write. A retry of a failed write
// only needs space for bytes not already on disk.
func (u *upload) plan(part span) (extra int64, complete bool, err error) {
	i := sort.Search(len(u.covered), func(i int) bool { return u.covered[i].end > part.start })
	if i < len(u.covered) && u.covered[i].start < part.end {
		r := u.covered[i]
		if r.start <= part.start && part.end <= r.end {
			return 0, true, nil
		}
		return 0, false, errRange
	}
	for r, write := range u.writes {
		if r == part && !write.active {
			return part.end - part.start - write.retained, false, nil
		}
		if part.start < r.end && r.start < part.end {
			return 0, false, errRange
		}
	}
	adjacent := i > 0 && u.covered[i-1].end == part.start || i < len(u.covered) && part.end == u.covered[i].start
	// At the fragment limit, still accept chunks that fill or narrow gaps.
	if len(u.writes) >= maxUploadRanges || !adjacent && len(u.writes)+len(u.covered) >= maxUploadRanges {
		return 0, false, errRange
	}
	return part.end - part.start, false, nil
}

func (u *upload) cover(part span) {
	i := sort.Search(len(u.covered), func(i int) bool { return u.covered[i].end >= part.start })
	j := i
	for j < len(u.covered) && u.covered[j].start <= part.end {
		part.start = min(part.start, u.covered[j].start)
		part.end = max(part.end, u.covered[j].end)
		j++
	}
	u.covered = slices.Replace(u.covered, i, j, part)
}
