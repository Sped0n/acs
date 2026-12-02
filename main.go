package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

func main() {
	args := os.Args[1:]
	if filepath.Base(os.Args[0]) == "acsctl" {
		if err := runControl(args, os.Stdin, os.Stdout, os.Stderr); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			fmt.Fprintln(os.Stderr, "acsctl:", err)
			os.Exit(1)
		}
		return
	}
	if len(args) > 0 && args[0] == "serve" {
		args = args[1:]
	}
	flags := flag.NewFlagSet("acs serve", flag.ExitOnError)
	listen := flags.String("listen", "127.0.0.1:8085", "HTTP listen address")
	dir := flags.String("dir", "./data", "cache directory")
	limit := flags.Int64("max-gib", 20, "maximum archive storage in GiB")
	secretFile := flags.String("secret-file", "", "file containing the runner's cache secret (required)")
	socket := flags.String("stats-socket", "", "Unix socket for acsctl (disabled by default)")
	_ = flags.Parse(args)
	if flags.NArg() != 0 || *secretFile == "" || *limit <= 0 || *limit > math.MaxInt64>>30 {
		flags.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := serve(ctx, *listen, *dir, *limit<<30, *secretFile, *socket)
	stop()
	if err != nil {
		log.Fatal(err)
	}
}

func serve(ctx context.Context, listen, dir string, limit int64, secretFile, socket string) error {
	secret, err := os.ReadFile(secretFile)
	if err != nil {
		return fmt.Errorf("read cache secret: %w", err)
	}
	secret = bytes.TrimSpace(secret)
	if len(secret) == 0 {
		return errors.New("cache secret is empty")
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	defer func() { _ = ln.Close() }()
	var control net.Listener
	if socket != "" {
		control, err = listenOperator(socket)
		if err != nil {
			return fmt.Errorf("listen on %s: %w", socket, err)
		}
		defer func() { _ = control.Close() }()
	}
	s, err := openStore(dir, limit)
	if err != nil {
		return err
	}
	defer func() { _ = s.close() }()
	server := &http.Server{
		Handler: cacheHandler(s, secret), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: time.Hour, WriteTimeout: time.Hour, IdleTimeout: time.Minute,
	}
	errs := make(chan error, 2)
	if control != nil {
		admin := &http.Server{Handler: s.operatorHandler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
		defer func() { _ = admin.Shutdown(context.Background()) }()
		go func() { errs <- admin.Serve(control) }()
	}
	log.Printf("serving %s on %s (limit %d GiB)", s.dir.Name(), ln.Addr(), limit>>30)
	go func() { errs <- server.Serve(ln) }()
	select {
	case err = <-errs:
	case <-ctx.Done():
	}
	return errors.Join(err, server.Shutdown(context.Background()))
}
