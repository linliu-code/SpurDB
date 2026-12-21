#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Puts the signed iceberg and avro extensions for <rust-target> in <dest>, so Iceberg mode
# starts without extensions.duckdb.org. Pinned by sha256, like the DuckDB sources.
# --check only compares the pin with Cargo.lock, so CI catches a DuckDB bump without a download.
set -euo pipefail
usage='usage: fetch-duckdb-extensions.sh <rust-target> <dest> | --check'
target=${1:?$usage}
source=licenses/duckdb-extensions/source.json
review='review and update licenses/duckdb-extensions before releasing.'
sys=$(awk '/^name = "libduckdb-sys"$/ { getline; gsub(/version = |"/, ""); print }' Cargo.lock)
if [ "$sys" != "$(jq -r '.libduckdb_sys' "$source")" ]; then
  echo "libduckdb-sys is $sys, the extensions are pinned for $(jq -r '.libduckdb_sys' "$source"): $review" >&2
  exit 1
fi
[ "$target" != --check ] || exit 0
dest=${2:?$usage}
case $target in
  x86_64-unknown-linux-gnu) platform=linux_amd64 ;;
  aarch64-unknown-linux-gnu) platform=linux_arm64 ;;
  x86_64-apple-darwin) platform=osx_amd64 ;;
  aarch64-apple-darwin) platform=osx_arm64 ;;
  *) echo "no DuckDB extension build for $target" >&2; exit 1 ;;
esac
version=$(jq -r '.duckdb_version' "$source")
sha256() { if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d ' ' -f 1; }
mkdir -p "$dest"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
for name in iceberg avro; do
  url=$(jq -r --arg v "$version" --arg p "$platform" --arg n "$name" \
    '.url | split("{version}") | join($v) | split("{platform}") | join($p) | split("{name}") | join($n)' "$source")
  curl -fsSL --retry 3 --retry-all-errors -o "$tmp/$name.gz" "$url"
  expected=$(jq -r --arg p "$platform" --arg n "$name" '.sha256[$p][$n]' "$source")
  if [ "$(sha256 "$tmp/$name.gz")" != "$expected" ]; then
    echo "$url does not match its pinned sha256: $review" >&2
    exit 1
  fi
  gunzip -c "$tmp/$name.gz" > "$dest/$name.duckdb_extension"
done
ls -l "$dest"
