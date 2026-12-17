const { errorInstances } = require('@scality/arsenal');

const { config } = require('../../../Config');

// allowRestore: a restore from a cold location writes through it, with a version id
const refusedApis = {
    objectPut: { allowRestore: true },
    initiateMultipartUpload: { allowRestore: true },
    objectPutPart: { allowRestore: true },
    completeMultipartUpload: { allowRestore: true },
    objectCopy: {},
    objectPutCopyPart: {},
    objectDelete: {},
    multiObjectDelete: {},
    objectPutTagging: {},
    objectDeleteTagging: {},
    objectPutACL: {},
    objectPutRetention: {},
    objectPutLegalHold: {},
    bucketPutObjectLock: {},
    bucketDelete: {},
    // only with an enabled expiration rule, checked by bucketPutLifecycle
    bucketPutLifecycle: {},
};

/**
 * Check whether a request is refused on a pull replication sink bucket
 * @param {BucketInfo} bucket - bucket the request writes to
 * @param {object} request - client request
 * @return {ArsenalError|null} InvalidBucketState if the request is refused, null otherwise
 */
function checkPullReplicationSink(bucket, request) {
    if (config.allowPullReplicationSinkWrites) {
        return null;
    }

    const refusedApi = refusedApis[request.apiMethod];
    if (!bucket.isPullReplicationSink() || !refusedApi) {
        return null;
    }

    const isRestore = request.headers['x-scal-s3-version-id'] !== undefined;
    if (isRestore && refusedApi.allowRestore) {
        return null;
    }

    return errorInstances.InvalidBucketState.customizeDescription(
        'This bucket is a pull replication sink, so only the replication can write to it',
    );
}

module.exports = { checkPullReplicationSink };
