#!/bin/sh
# Checks the deepgram package outside the project workspace (whose lock is
# currently blocked by another member). Usage: sdk/check.sh [verb args...]
set -eu
BLOOD="${BLOOD:-/Users/rizelscarlett/.local/share/in-retrospect-blood/bin/blood}"
src="$(cd "$(dirname "$0")" && pwd)"
work="${TMPDIR:-/tmp}/deepgram-sdk-check"
rm -rf "$work"
mkdir -p "$work"
for f in "$src"/*.blood "$src"/package.blood; do
  cp "$f" "$work/"
done
if [ -f "$src/blood-lint.json" ]; then cp "$src/blood-lint.json" "$work/"; fi
cp -R "$src/host" "$work/host"
if [ -d "$src/node_modules" ]; then cp -R "$src/node_modules" "$work/node_modules"; fi
if [ -d "$src/test" ]; then cp -R "$src/test" "$work/test"; fi
if [ -d "$src/examples" ]; then cp -R "$src/examples" "$work/examples"; fi
cd "$work"
exec "$BLOOD" "$@"
