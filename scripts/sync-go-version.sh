#!/usr/bin/env bash
set -euo pipefail

nix_version=$(nix develop --command env GOTOOLCHAIN=local GO111MODULE=off go env GOVERSION)
if [[ ! "$nix_version" =~ ^go[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  printf 'Nix must provide a stable Go patch release, got %s
' "$nix_version" >&2
  exit 1
fi
version=${nix_version#go}
module_version=$(awk '$1 == "go" {print $2}' go.mod)

if [[ "$module_version" != "$version" ]]; then
  nix develop --command env GOTOOLCHAIN=local go mod edit -go="$version"
  printf 'go.mod updated to Go %s
' "$version"
fi
