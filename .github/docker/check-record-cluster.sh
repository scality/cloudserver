#!/bin/bash

# The destination records must live in the record cluster, at MetaData key
# format v0 as in production, and never in the S3 metadata cluster.

set -eu -o pipefail

SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
CONSTANTS=$SCRIPT_DIR/../../constants

S3_BUCKETD=localhost:9000
RECORD_BUCKETD=localhost:9001
RECORDS_BUCKET=$(node -p "require('$CONSTANTS').accountResourcesBucket")
# The marker key of the record store, at MetaData key format v0. At v1 the
# raw key starts with "\x7fM", so the listing range does not hold it.
MARKER_KEY=$(node -p "const c = require('$CONSTANTS'); 'format' + c.splitter + c.notificationDestinationKeyTag")

code=$(curl -sS --max-time 10 -o /dev/null -w '%{http_code}' "$S3_BUCKETD/default/attributes/$RECORDS_BUCKET") || true
if [ "$code" != 404 ]; then
    echo "error: the S3 metadata cluster answers $code for $RECORDS_BUCKET, not 404" >&2
    exit 1
fi

# A Basic listing ignores "prefix". Thus the check lists the range from the
# marker key to the marker key.
listing=$(curl -sSfG --max-time 10 --data listingType=Basic \
    --data-urlencode "gte=$MARKER_KEY" --data-urlencode "lte=$MARKER_KEY" \
    "$RECORD_BUCKETD/default/bucket/$RECORDS_BUCKET") || {
    echo "error: the record cluster cannot list $RECORDS_BUCKET" >&2
    exit 1
}
if ! jq -e --arg key "$MARKER_KEY" 'any(.[]; .key == $key)' <<< "$listing" > /dev/null; then
    echo "error: the record cluster has no key $MARKER_KEY at MetaData key format v0: $listing" >&2
    exit 1
fi

echo "the destination records live in the record cluster, at MetaData key format v0"
