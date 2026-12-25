#!/usr/bin/env bash
# Regenerates the certificates used by the specs and tools. The keys are test
# data only. Needs OpenSSL 3.4 or later.
set -euo pipefail
cd "$(dirname "$0")"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

key() { openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:prime256v1 -out "$1"; }
issue() { # file subject subject-alternative-name
  key "$1.key"
  openssl req -new -key "$1.key" -subj "/CN=$2" -out "$tmp/$1.csr"
  printf 'subjectAltName=%s\n' "$3" > "$tmp/$1.ext"
  openssl x509 -req -in "$tmp/$1.csr" -CA ca.crt -CAkey "$tmp/ca.key" -set_serial "0x$(openssl rand -hex 8)" \
    -days 36500 -extfile "$tmp/$1.ext" -out "$1.crt"
}
# For certificate hashes. All are valid from the beginning of 2026, until the date
# given.
pinned() { # file end option...
  local file="pinned-$1.crt" end="$2"
  shift 2
  openssl req -x509 -nodes -subj "/CN=pinned.example" -not_before 20260101000000Z -not_after "${end}Z" \
    -keyout pinned.key -out "$file" "$@"
}

key "$tmp/ca.key"
openssl req -x509 -key "$tmp/ca.key" -subj "/CN=web-transport spec CA" -days 36500 -out ca.crt
issue server localhost "DNS:localhost,DNS:server.example,IP:127.0.0.1,IP:::1"
issue other other.example "DNS:other.example,DNS:*.wild.example"

pinned long 20260115000001 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1
pinned rsa 20260115000000 -newkey rsa:2048
pinned p384 20260115000000 -newkey ec -pkeyopt ec_paramgen_curve:secp384r1
pinned v1 20260115000000 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -x509v1
# The only one that a server uses, so its key is kept.
pinned good 20260115000000 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1
