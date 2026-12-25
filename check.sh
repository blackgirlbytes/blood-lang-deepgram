#!/bin/sh
set -eu
BLOOD="${BLOOD:-blood}"
src="$(cd "$(dirname "$0")" && pwd)"
isolated_copy="${TMPDIR:-/tmp}/deepgram-sdk-check"
rm -rf "$isolated_copy"
mkdir -p "$isolated_copy"
cp "$src"/*.blood "$src/blood-lint.json" "$isolated_copy/"
cp -R "$src/host" "$src/test" "$src/examples" "$isolated_copy/"
if [ -d "$src/node_modules" ]; then cp -R "$src/node_modules" "$isolated_copy/node_modules"; fi
cd "$isolated_copy"
exec "$BLOOD" "$@"
