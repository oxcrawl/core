#!/bin/sh
# Prepare the local data directory, then run oxcrawl-local.
# The LAN image mounts a volume at /var/lib/oxcrawl.
set -eu
mkdir -p /var/lib/oxcrawl/runtime /var/lib/oxcrawl/tmp
chmod 700 /var/lib/oxcrawl/runtime
exec /usr/local/bin/oxcrawl-local "$@"
