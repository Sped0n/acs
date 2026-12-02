package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const api = "/_apis/artifactcache"

var (
	errRequest   = errors.New("invalid cache request")
	contentRange = regexp.MustCompile(`^bytes ([0-9]+)-([0-9]+)/\*$`)
	runIDPattern = regexp.MustCompile(`^\w+$`)
)

type job struct {
	scope
	run string
}

func authenticate(h http.Header, secret []byte) (job, bool) {
	j := job{scope{h.Get("Forgejo-Cache-Repo"), h.Get("Forgejo-Cache-WriteIsolationKey")}, h.Get("Forgejo-Cache-RunNumber")}
	ts := h.Get("Forgejo-Cache-Timestamp")
	started, err := strconv.ParseInt(ts, 10, 64)
	if err != nil || started < 0 || started > time.Now().Unix() || j.Repo == "" || j.run == "" {
		return job{}, false
	}
	mac := hmac.New(sha256.New, secret)
	_, _ = fmt.Fprintf(mac, "%s>%s>%s>%s", j.Repo, j.run, ts, j.Isolation)
	signature, err := hex.DecodeString(h.Get("Forgejo-Cache-MAC"))
	return j, err == nil && hmac.Equal(signature, mac.Sum(nil))
}

type endpoint func(http.ResponseWriter, *http.Request, job) error

func cacheHandler(s *store, secret []byte) http.Handler {
	mux := http.NewServeMux()
	route := func(pattern string, handle endpoint) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			j, ok := authenticate(r.Header, secret)
			if !ok {
				http.Error(w, "invalid runner signature", http.StatusForbidden)
				return
			}
			if err := handle(w, r, j); err != nil {
				s.writeError(w, err)
			}
		})
	}
	route("POST "+api+"/caches", s.reserveCache)
	route("PATCH "+api+"/caches/{id}", s.uploadChunk)
	route("POST "+api+"/caches/{id}", s.commitCache)
	route("GET "+api+"/cache", s.findCache)
	route("GET "+api+"/artifacts/{id}", s.downloadArchive)
	// Forgejo's clean endpoint acknowledges the request without deleting caches.
	route("POST "+api+"/clean", func(w http.ResponseWriter, _ *http.Request, _ job) error { return reply(w, struct{}{}) })
	return mux
}

func (s *store) writeError(w http.ResponseWriter, err error) {
	var status int
	switch {
	case errors.Is(err, errRequest), errors.Is(err, errRange):
		status = http.StatusBadRequest
	case errors.Is(err, errMissing):
		status = http.StatusNotFound
	case errors.Is(err, errConflict):
		status = http.StatusConflict
	case errors.Is(err, errTooLarge):
		status = http.StatusRequestEntityTooLarge
	case errors.Is(err, errFull):
		s.mu.Lock()
		s.activity.StorageRejections++
		s.mu.Unlock()
		status = http.StatusInsufficientStorage
	default:
		log.Printf("cache: %v", err)
		status = http.StatusInternalServerError
	}
	http.Error(w, http.StatusText(status), status)
}

func reply(w http.ResponseWriter, value any) error {
	w.Header().Set("Content-Type", "application/json")
	return json.NewEncoder(w).Encode(value)
}

func requestJSON(w http.ResponseWriter, r *http.Request, value any) error {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<10))
	if err != nil || (len(data) != 0 && json.Unmarshal(data, value) != nil) {
		return errRequest
	}
	return nil
}

func (s *store) reserveCache(w http.ResponseWriter, r *http.Request, j job) error {
	var req struct {
		Key, Version string
		CacheSize    int64
	}
	if err := requestJSON(w, r, &req); err != nil || req.Key == "" || req.CacheSize < 0 {
		return errRequest
	}
	if req.CacheSize > s.limit {
		return errTooLarge
	}
	id, err := s.reserve(cacheKey{j.scope, strings.ToLower(req.Key), req.Version}, j.run, req.CacheSize)
	if err != nil {
		return err
	}
	return reply(w, map[string]int64{"cacheId": id})
}

func (s *store) uploadChunk(w http.ResponseWriter, r *http.Request, j job) error {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	bounds := contentRange.FindStringSubmatch(r.Header.Get("Content-Range"))
	if err != nil || bounds == nil {
		return errRequest
	}
	start, err1 := strconv.ParseInt(bounds[1], 10, 64)
	last, err2 := strconv.ParseInt(bounds[2], 10, 64)
	if err1 != nil || err2 != nil || last < start || last == math.MaxInt64 {
		return errRange
	}
	part := span{start, last + 1}
	if r.ContentLength >= 0 && r.ContentLength != part.end-part.start {
		return errRange
	}
	if err := s.upload(id, j, part, r.Body); err != nil {
		return err
	}
	return reply(w, struct{}{})
}

func (s *store) commitCache(w http.ResponseWriter, r *http.Request, j job) error {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	var req struct{ Size *int64 }
	// Forgejo also accepts an empty commit body after a sized reservation.
	if err != nil || requestJSON(w, r, &req) != nil {
		return errRequest
	}
	if err := s.commit(id, j, req.Size); err != nil {
		return err
	}
	return reply(w, struct{}{})
}

func (s *store) findCache(w http.ResponseWriter, r *http.Request, j job) error {
	q := r.URL.Query()
	const maxKeys = 10 // primary key plus restore keys, as in actions/cache
	keys := strings.SplitN(strings.ToLower(q.Get("keys")), ",", maxKeys+1)
	if len(keys) > maxKeys || slices.Contains(keys, "") {
		return errRequest
	}
	id, key, err := s.lookup(r.Context(), j.scope, keys, q.Get("version"))
	if err != nil {
		return err
	}
	if id == 0 {
		s.mu.Lock()
		s.activity.LookupMisses++
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
	proxy, err := url.Parse(r.Header.Get("Forgejo-Cache-Host"))
	runID := r.Header.Get("Forgejo-Cache-RunId")
	if err != nil || proxy.Host == "" || (proxy.Scheme != "http" && proxy.Scheme != "https") || !runIDPattern.MatchString(runID) {
		return errRequest
	}
	location := proxy.JoinPath(runID, api, "artifacts", strconv.FormatInt(id, 10))
	if err = reply(w, map[string]string{"result": "hit", "cacheKey": key, "archiveLocation": location.String()}); err != nil {
		return err
	}
	s.mu.Lock()
	s.activity.LookupHits++
	s.mu.Unlock()
	return nil
}

func (s *store) downloadArchive(w http.ResponseWriter, r *http.Request, j job) error {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		return errRequest
	}
	file, release, err := s.openArchive(id, j.scope)
	if err != nil {
		return err
	}
	defer release()
	w.Header().Set("Content-Type", "application/octet-stream")
	http.ServeContent(w, r, "archive", time.Time{}, file)
	return nil
}
