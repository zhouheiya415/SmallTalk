#!/usr/bin/env sh
set -eu
cd "$(dirname "$0")"

if [ -f password.local ]; then
  CHAT_PASSWORD="$(head -n 1 password.local)"
  export CHAT_PASSWORD
fi

exec node server.js --open
