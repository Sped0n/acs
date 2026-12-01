package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"time"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8085", "HTTP listen address")
	dir := flag.String("dir", "./data", "cache directory")
	limit := flag.Int64("max-gib", 20, "maximum archive storage in GiB")
	secretFile := flag.String("secret-file", "", "file containing the runner's cache secret (required)")
	flag.Parse()
	if flag.NArg() != 0 || *secretFile == "" || *limit <= 0 || *limit > math.MaxInt64>>30 {
		flag.Usage()
		os.Exit(2)
	}
	if err := serve(*listen, *dir, *limit<<30, *secretFile); err != nil {
		log.Fatal(err)
	}
}

func serve(listen, dir string, limit int64, secretFile string) error {
	secret, err := os.ReadFile(secretFile)
	if err != nil {
		return fmt.Errorf("read cache secret: %w", err)
	}
	secret = bytes.TrimSpace(secret)
	if len(secret) == 0 {
		return errors.New("cache secret is empty")
	}
	s, err := openStore(dir, limit)
	if err != nil {
		return err
	}
	defer func() { _ = s.close() }()
	server := &http.Server{
		Addr:              listen,
		Handler:           cacheHandler(s, secret),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       time.Hour,
		WriteTimeout:      time.Hour,
		IdleTimeout:       time.Minute,
	}
	log.Printf("serving %s on %s (limit %d GiB)", s.dir.Name(), listen, limit>>30)
	return server.ListenAndServe()
}
