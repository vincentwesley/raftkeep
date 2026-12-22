#!/bin/sh
# Builds the browser demo into dist/web (static files, ready for Cloudflare Pages).
set -eu
cd "$(dirname "$0")/.."
out=dist/web
rm -rf "$out"
mkdir -p "$out"
GOOS=js GOARCH=wasm go build -trimpath -ldflags="-s -w" -o "$out/raftkeep.wasm" ./cmd/wasm
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" "$out/wasm_exec.js"
cp web/index.html web/app.js web/explain.js web/style.css web/_headers "$out/"
# Every deployed file must stay under Cloudflare's 25 MiB limit.
for f in "$out"/*; do
  size=$(wc -c < "$f")
  if [ "$size" -ge 26214400 ]; then echo "$f is $size bytes, over 25 MiB" >&2; exit 1; fi
done
ls -l "$out"
