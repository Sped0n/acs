package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// Run the binary entry point in subprocesses, including under go test -race.
func TestMain(m *testing.M) {
	if os.Getenv("ACS_TEST_EXEC") == "1" {
		main()
		return
	}
	os.Exit(m.Run())
}

func TestStatsTimesOutOnStalledBody(t *testing.T) {
	t.Chdir(t.TempDir())
	ln, err := net.Listen("unix", "stats.sock")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "{")
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second): // bound the test if the client never times out
		}
	})}
	go func() { _ = server.Serve(ln) }()
	t.Cleanup(func() { _ = server.Close() })
	var out bytes.Buffer
	err = runControl([]string{"stats", "-json", "-socket", "stats.sock"}, nil, &out, io.Discard)
	if !errors.Is(err, context.DeadlineExceeded) || out.Len() != 0 {
		t.Fatalf("stalled stats returned %q, %v", &out, err)
	}
}

func TestDaemonAndOperator(t *testing.T) {
	dir, err := os.MkdirTemp("", "acs-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"acs", "acsctl"} {
		if err = os.Symlink(bin, filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	secret, socket := filepath.Join(dir, "secret"), filepath.Join(dir, "stats.sock")
	if err = os.WriteFile(secret, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	command := func(name string, args ...string) *exec.Cmd {
		cmd := exec.CommandContext(t.Context(), filepath.Join(dir, name), args...)
		cmd.Env = append(os.Environ(), "ACS_TEST_EXEC=1", "GORACE=atexit_sleep_ms=0")
		return cmd
	}
	start := func(legacy, enable bool) (string, func()) {
		t.Helper()
		args := []string{"-dir", dir, "-listen", "127.0.0.1:0", "-secret-file", secret, "-max-gib", "1"}
		if !legacy {
			args = append([]string{"serve"}, args...)
		}
		if enable {
			args = append(args, "-stats-socket", socket)
		}
		cmd := command("acs", args...)
		logfile, createErr := os.CreateTemp(dir, "daemon-log")
		if createErr != nil {
			t.Fatal(createErr)
		}
		cmd.Stderr = logfile
		if startErr := cmd.Start(); startErr != nil {
			t.Fatal(startErr)
		}
		_ = logfile.Close()
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		stop := func() { _ = cmd.Process.Kill(); <-done }
		t.Cleanup(stop)
		addr := regexp.MustCompile(` on (127\.0\.0\.1:\d+) `)
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			data, readErr := os.ReadFile(logfile.Name())
			if readErr != nil {
				t.Fatal(readErr)
			}
			if parts := addr.FindSubmatch(data); parts != nil {
				return "http://" + string(parts[1]), stop
			}
			select {
			case <-done:
				t.Fatalf("daemon exited: %s", data)
			case <-time.After(10 * time.Millisecond):
			}
		}
		t.Fatal("daemon did not start")
		return "", nil
	}
	ctl := func(input string, args ...string) (string, string, error) {
		cmd := command("acsctl", append(args, "-socket", socket)...)
		cmd.Stdin = strings.NewReader(input)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, runErr := cmd.Output()
		return string(out), stderr.String(), runErr
	}
	readStats := func() stats {
		t.Helper()
		out, msg, runErr := ctl("", "stats", "-json")
		if runErr != nil {
			t.Fatalf("stats: %v %s", runErr, msg)
		}
		var s stats
		if decodeErr := json.Unmarshal([]byte(out), &s); decodeErr != nil {
			t.Fatal(decodeErr)
		}
		return s
	}
	base, stop := start(true, false)
	if _, statErr := os.Lstat(socket); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("legacy created socket: %v", statErr)
	}
	request := func(method, path, body string, status int, headers ...string) []byte {
		t.Helper()
		r, reqErr := http.NewRequestWithContext(t.Context(), method, base+path, strings.NewReader(body))
		if reqErr != nil {
			t.Fatal(reqErr)
		}
		r.Header = runnerHeaders("org/repo", "")
		for i := 0; i < len(headers); i += 2 {
			r.Header.Set(headers[i], headers[i+1])
		}
		resp, reqErr := http.DefaultClient.Do(r)
		if reqErr != nil {
			t.Fatal(reqErr)
		}
		defer func() { _ = resp.Body.Close() }()
		data, reqErr := io.ReadAll(resp.Body)
		if reqErr != nil || resp.StatusCode != status {
			t.Fatalf("%s: %s %q %v", path, resp.Status, data, reqErr)
		}
		return data
	}
	request("GET", api+"/cache?keys=x", "", 204)
	stop()
	base, stop = start(false, true)
	info, err := os.Stat(socket)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatal(info.Mode())
	}
	out, msg, err := ctl("", "stats")
	if err != nil || !strings.Contains(out, "hit rate: —") {
		t.Fatalf("empty stats: %q %s %v", out, msg, err)
	}
	request("GET", "/v1/stats", "", 404)
	request("POST", "/v1/clear", "", 404)
	cache := api + "/cache?keys=build&version=v"
	request("GET", cache, "", 204)
	var reservation struct{ CacheID int64 }
	if err = json.Unmarshal(request("POST", api+"/caches", `{"key":"build","version":"v"}`, 200), &reservation); err != nil {
		t.Fatal(err)
	}
	path := fmt.Sprintf("%s/caches/%d", api, reservation.CacheID)
	request("PATCH", path, "abc", 200, "Content-Range", "bytes 0-2/*")
	request("POST", path, `{"size":3}`, 200)
	request("GET", cache, "", 200)
	first := readStats()
	if first.UsedBytes != 3 || first.LimitBytes != 1<<30 || first.PendingUploads != 0 || first.LookupHits != 1 || first.LookupMisses != 1 || first.StartedAt.IsZero() {
		t.Fatal(first)
	}
	stop() // leave the socket behind as an unclean exit would
	if stoppedOut, _, callErr := ctl("", "stats", "-json"); callErr == nil || stoppedOut != "" {
		t.Fatalf("stopped daemon returned %q %v", stoppedOut, callErr)
	}
	base, stop = start(false, true)
	after := readStats()
	if after.UsedBytes != 3 || after.activity != (activity{StartedAt: after.StartedAt}) || !after.StartedAt.After(first.StartedAt) {
		t.Fatal(after)
	}
	for _, answer := range []string{"\n", "n\n", "", "y"} {
		if _, prompt, callErr := ctl(answer, "clear"); callErr != nil || !strings.Contains(prompt, "[yN]") {
			t.Fatalf("prompt: %q %v", prompt, callErr)
		}
	}
	request("GET", cache, "", 200)
	out, msg, err = ctl("y\n", "clear")
	if err != nil || !strings.Contains(out, "Cleared 1 archive and freed 3 B.") {
		t.Fatalf("clear: %q %s %v", out, msg, err)
	}
	if got := readStats(); got.UsedBytes != 0 || got.EvictedArchives != 0 || got.LookupHits != 1 {
		t.Fatal(got)
	}
	stop()
}
