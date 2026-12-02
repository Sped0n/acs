# ACS

ACS is a cache server for Forgejo Runner.

## Run beside the runner

Build with Go 1.26:

```sh
go build -o acs ./cmd/acs
./acs -dir /var/cache/acs -max-gib 20 -secret-file /run/secrets/forgejo-cache
```

Set the runner's `cache.external_server` to `http://127.0.0.1:8085` and `cache.secret_url` to the shared secret file URL. Use a dedicated random secret, not the registration token. Keep the listener on loopback and the secret and cache directory out of job containers.

## Inspect or clear the cache

Start ACS with `-stats-socket /run/acs/stats.sock` in a private directory owned by the daemon. Run the same binary as `acsctl`:

```sh
ln -s acs acsctl
sudo ./acsctl stats
sudo ./acsctl stats -json
sudo ./acsctl clear
```

Use `-socket PATH` on either command to select a different socket.

## Storage

`-max-gib` defaults to 20. Sized uploads reserve capacity without evicting archives. Writes evict the least recently used archives as needed. ACS never evicts an active transfer. If space is unavailable, the save returns `507`. Use a filesystem quota for a hard limit that includes SQLite and filesystem overhead.

One process owns `acs-v2/` under `-dir`. SQLite stores metadata. Archive bytes stay in files. Restarting preserves complete archives and their eviction order, and discards incomplete or truncated archives. New reservations reclaim uploads idle for over an hour. ACS leaves the old `actcache` and `acs-v1/` directories untouched.

## Development

Run `nix develop -c prek run --all-files` for formatting, diagnostics, lint, and race tests.
