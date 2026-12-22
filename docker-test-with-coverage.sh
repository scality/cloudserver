#!/bin/bash

# Start each server directly rather than through `yarn start`, so that they
# get the stop signal and keep logging until they are done: the container
# lives as long as cloudserver drains, and exits with its exit code.

export NODE_V8_COVERAGE=/usr/src/app/coverage/tmp
rm -rf "$NODE_V8_COVERAGE"

: > /artifacts/s3.log
: > /artifacts/s3-stderr.log
for server in mdserver.js dataserver.js index.js; do
    node "$server" >> /artifacts/s3.log 2>> /artifacts/s3-stderr.log &
done
PID=$!

STOPPING=
stop() {
    STOPPING=1
    kill -TERM $(jobs -p) 2>/dev/null || true
}
trap stop SIGTERM

wait $PID
STATUS=$?
if [ -n "$STOPPING" ]; then
    # wait returns as soon as the trap runs: wait again for cloudserver to exit
    wait $PID
    STATUS=$?
fi
wait

echo "Cloudserver exited with code $STATUS, generating coverage report..."
c8 report --reports-dir /coverage/test --reporter=lcov --reporter=text-summary
exit $STATUS
