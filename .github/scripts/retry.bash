#!/bin/bash
# We run the given command up to 3 times, 15 seconds apart.
# We need it for "docker compose up -d": ghcr.io sometimes drops the connection
# during an image pull (EOF), and the job fails before any test runs. Running
# "up -d" again is safe: it only starts what is not running yet.
# Example: .github/scripts/retry.bash docker compose --profile mongo up -d
for attempt in 1 2 3; do
    "$@" && exit 0
    rc=$?
    echo "Attempt ${attempt} failed (exit ${rc}): $*" >&2
    [ "${attempt}" -lt 3 ] && sleep 15
done
exit ${rc}
