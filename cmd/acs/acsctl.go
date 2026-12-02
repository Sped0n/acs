package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/dustin/go-humanize"
)

func runControl(args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	const usage = "usage: acsctl stats [-json] [-socket PATH] | acsctl clear [-socket PATH]"
	if len(args) == 0 {
		return errors.New(usage)
	}
	command := args[0]
	if command == "-h" || command == "--help" {
		_, err := fmt.Fprintln(stdout, usage)
		return err
	}
	if command != "stats" && command != "clear" {
		return errors.New(usage)
	}
	flags := flag.NewFlagSet("acsctl "+command, flag.ContinueOnError)
	flags.SetOutput(stderr)
	socket := flags.String("socket", defaultSocket, "ACS operator socket")
	var asJSON bool
	if command == "stats" {
		flags.BoolVar(&asJSON, "json", false, "print JSON")
	}
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New(usage)
	}

	method := http.MethodGet
	if command == "clear" {
		if _, err := fmt.Fprint(stderr, "Clear all ACS archives and cancel unfinished uploads? [yN] "); err != nil {
			return err
		}
		answer, err := bufio.NewReader(stdin).ReadString('\n')
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch strings.ToLower(strings.TrimSpace(answer)) {
		case "y", "yes":
			method = http.MethodPost
		default:
			return nil
		}
	}
	dialer := net.Dialer{Timeout: 3 * time.Second}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return dialer.DialContext(ctx, "unix", *socket)
	}}
	defer transport.CloseIdleConnections()
	client := http.Client{Transport: transport, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}
	if command == "stats" {
		client.Timeout = 3 * time.Second
	}
	req, err := http.NewRequest(method, "http://acs/v1/"+command, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	partial := command == "clear" && resp.StatusCode == http.StatusInternalServerError
	if resp.StatusCode != http.StatusOK && !partial {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(msg)))
	}
	decoder := json.NewDecoder(resp.Body)
	if command == "clear" {
		var result clearResult
		if err = decoder.Decode(&result); err != nil {
			return err
		}
		noun := "archives"
		if result.ClearedArchives == 1 {
			noun = "archive"
		}
		if _, err = fmt.Fprintf(stdout, "Cleared %d %s and freed %s.\n", result.ClearedArchives, noun, humanize.IBytes(uint64(result.FreedBytes))); err != nil {
			return err
		}
		if resp.StatusCode != http.StatusOK {
			return errors.New("clear incomplete; see daemon log")
		}
		return nil
	}
	var snapshot stats
	if err = decoder.Decode(&snapshot); err != nil {
		return err
	}
	if asJSON {
		return json.NewEncoder(stdout).Encode(snapshot)
	}
	rate := "—"
	if n := snapshot.LookupHits + snapshot.LookupMisses; n != 0 {
		rate = fmt.Sprintf("%.1f%%", 100*float64(snapshot.LookupHits)/float64(n))
	}
	_, err = fmt.Fprintf(stdout, "Archive budget: %s used of %s\nPending uploads: %d\nLookups: %d hits, %d misses (hit rate: %s)\nEvicted: %d archives, %s\nStorage rejections: %d\nStarted: %s\n",
		humanize.IBytes(uint64(snapshot.UsedBytes)), humanize.IBytes(uint64(snapshot.LimitBytes)), snapshot.PendingUploads,
		snapshot.LookupHits, snapshot.LookupMisses, rate, snapshot.EvictedArchives, humanize.IBytes(snapshot.EvictedBytes),
		snapshot.StorageRejections, snapshot.StartedAt.Format(time.RFC3339))
	return err
}
