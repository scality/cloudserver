const { errorInstances } = require('@scality/arsenal');

const { config } = require('../../../Config');

/**
 * Check whether a bucket is read-only because of pull replication
 * @param {BucketInfo} bucket - bucket the request writes to
 * @param {function} [bypass] - called only on a read-only bucket: returns true to let the request through
 * @return {ArsenalError|null} InvalidBucketState if the bucket is read-only, null otherwise
 */
function checkPullReplicationReadOnly(bucket, bypass) {
    if (config.allowPullReplicationSinkWrites || !bucket.isPullReplicationSink() || bypass?.()) {
        return null;
    }

    return errorInstances.InvalidBucketState.customizeDescription(
        'This bucket is a pull replication sink, so only the replication can write to it',
    );
}

module.exports = { checkPullReplicationReadOnly };
