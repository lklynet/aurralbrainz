#!/bin/sh
set -eu
REPO=${REPO:-/opt/aurral-data}
[ -e "$REPO/.git" ] || exit 0
export GIT_TERMINAL_PROMPT=0
before=$(git -C "$REPO" rev-parse HEAD)
git -C "$REPO" -c http.lowSpeedLimit=1000 -c http.lowSpeedTime=30 pull --ff-only --quiet origin main
after=$(git -C "$REPO" rev-parse HEAD)
if [ "$before" != "$after" ]; then
  echo "updated $REPO: $before -> $after"
fi
