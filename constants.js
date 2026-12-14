const crypto = require('crypto');

const constants = {
    /*
     * Splitter is used to build the object name for the overview of a
     * multipart upload and to build the object names for each part of a
     * multipart upload.  These objects with large names are then stored in
     * metadata in a "shadow bucket" to a real bucket.  The shadow bucket
     * contains all ongoing multipart uploads.  We include in the object
     * name some of the info we might need to pull about an open multipart
     * upload or about an individual part with each piece of info separated
     * by the splitter.  We can then extract each piece of info by splitting
     * the object name string with this splitter.
     * For instance, assuming a splitter of '...!*!',
     * the name of the upload overview would be:
     *   overview...!*!objectKey...!*!uploadId
     * For instance, the name of a part would be:
     *   uploadId...!*!partNumber
     *
     * The sequence of characters used in the splitter should not occur
     * elsewhere in the pieces of info to avoid splitting where not
     * intended.
     *
     * Splitter is also used in adding bucketnames to the
     * namespacerusersbucket.  The object names added to the
     * namespaceusersbucket are of the form:
     * canonicalID...!*!bucketname
     */

    splitter: '..|..',
    // BACKWARD: This line will be removed when removing backward compatibility
    oldSplitter: 'splitterfornow',
    usersBucket: 'users..bucket',
    oldUsersBucket: 'namespaceusersbucket',
    // MPU Bucket Prefix is used to create the name of the shadow
    // bucket used for multipart uploads.  There is one shadow mpu
    // bucket per bucket and its name is the mpuBucketPrefix followed
    // by the name of the final destination bucket for the object
    // once the multipart upload is complete.
    mpuBucketPrefix: 'mpuShadowBucket',
    blacklistedPrefixes: { bucket: [], object: [] },
    // GCP Object Tagging Prefix
    gcpTaggingPrefix: 'aws-tag-',
    // PublicId is used as the canonicalID for a request that contains
    // no authentication information.  Requestor can access
    // only public resources
    publicId: 'http://acs.amazonaws.com/groups/global/AllUsers',
    // All Authenticated Users is an ACL group.
    allAuthedUsersId: 'http://acs.amazonaws.com/groups/global/AuthenticatedUsers',
    // LogId is used for the AWS logger to write the logs
    // to the destination bucket.  This style of logging is
    // to be implemented later but the logId is used in the
    // ACLs.
    logId: 'http://acs.amazonaws.com/groups/s3/LogDelivery',
    emptyFileMd5: 'd41d8cd98f00b204e9800998ecf8427e',

    // Number of sub-directories for file backend
    folderHash: 3511, // Prime number
    // AWS only returns 1000 on a listing
    // http://docs.aws.amazon.com/AmazonS3/latest/API/
    //      RESTBucketGET.html#RESTBucketGET-requests
    listingHardLimit: 1000,

    // AWS sets a minimum size limit for parts except for the last part.
    // http://docs.aws.amazon.com/AmazonS3/latest/API/mpUploadComplete.html
    minimumAllowedPartSize: 5242880,

    // AWS sets a maximum total parts limit
    // https://docs.aws.amazon.com/AmazonS3/latest/API/mpUploadUploadPart.html
    maximumAllowedPartCount: 10000,

    gcpMaximumAllowedPartCount: 1024,

    // Max size on put part or copy part is 5GB. For functional
    // testing use 110 MB as max
    maximumAllowedPartSize: process.env.MPU_TESTING === 'yes' ? 110100480 : 5368709120,

    // Max size allowed in a single put object request is 5GB
    // https://docs.aws.amazon.com/AmazonS3/latest/dev/UploadingObjects.html
    maximumAllowedUploadSize: 5368709120,

    // AWS states max size for user-defined metadata (x-amz-meta- headers) is
    // 2 KB: http://docs.aws.amazon.com/AmazonS3/latest/API/RESTObjectPUT.html
    // In testing, AWS seems to allow up to 88 more bytes, so we do the same.
    maximumMetaHeadersSize: 2136,

    // Maximum HTTP headers size allowed
    maxHttpHeadersSize: 14122,

    // AWS sets the maximum number of objects deleted to 1000 for multiDeleteObjects
    // https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
    maxMultiObjectDeleteLen: 1000,

    oneMegaBytes: 1024 * 1024,
    halfMegaBytes: 512 * 1024,

    // Some apis may need a custom body length limit
    // Caution : Users will be able to override these values in config.json
    defaultApiBodySizeLimits: {
        // Multi Objects Delete request can be large : up to 1000 keys of 1024 bytes is
        // already 1mb, with the other fields it could reach 2mb
        multiObjectDelete: 2 * 1024 * 1024,
        // AWS sets the maximum size for bucket policies to 20 KB
        // https://docs.aws.amazon.com/AmazonS3/latest/userguide/add-bucket-policy.html
        bucketPutPolicy: 20 * 1024,
    },

    // hex digest of sha256 hash of empty string:
    emptyStringHash: crypto.createHash('sha256').update('', 'binary').digest('hex'),

    // Queries supported by AWS that we do not currently support.
    // Non-bucket queries
    unsupportedQueries: [
        'accelerate',
        'analytics',
        'inventory',
        'metrics',
        'policyStatus',
        'publicAccessBlock',
        'requestPayment',
        'torrent',
    ],

    // Headers supported by AWS that we do not currently support.
    unsupportedHeaders: [
        'x-amz-server-side-encryption-customer-algorithm',
        'x-amz-server-side-encryption-context',
        'x-amz-server-side-encryption-customer-key',
        'x-amz-server-side-encryption-customer-key-md5',
    ],

    // user metadata header to set object locationConstraint
    objectLocationConstraintHeader: 'x-amz-meta-scal-location-constraint',
    lastModifiedHeader: 'x-amz-meta-x-scal-last-modified',
    legacyLocations: ['sproxyd', 'legacy'],
    // declare here all existing service accounts and their properties
    // (if any, otherwise an empty object)
    serviceAccountProperties: {
        'replication': {},
        'lifecycle': {},
        'gc': {},
        'md-ingestion': {
            canReplicate: true,
        },
    },
    /* eslint-disable camelcase */
    externalBackends: { aws_s3: true, azure: true, gcp: true, pfs: true, tlp: true },
    // some of the available data backends  (if called directly rather
    // than through the multiple backend gateway) need a key provided
    // as a string as first parameter of the get/delete methods.
    clientsRequireStringKey: { sproxyd: true, cdmi: true },
    // healthcheck default call from nginx is every 2 seconds
    // for external backends, don't call unless at least 1 minute
    // (60,000 milliseconds) since last call
    externalBackendHealthCheckInterval: 60000,
    versioningNotImplBackends: { azure: true, gcp: true },
    mpuMDStoredExternallyBackend: { aws_s3: true, gcp: true },
    skipBatchDeleteBackends: { azure: true, gcp: true },
    s3HandledBackends: { azure: true, gcp: true },
    hasCopyPartBackends: { aws_s3: true, gcp: true },
    /* eslint-enable camelcase */
    mpuMDStoredOnS3Backend: { azure: true },
    azureAccountNameRegex: /^[a-z0-9]{3,24}$/,
    base64Regex: new RegExp('^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$'),
    productName: 'APN/1.0 Scality/1.0 Scality CloudServer for Zenko',
    // location constraint delimiter
    zenkoSeparator: ':',
    bucketOwnerActions: [
        'bucketDeleteCors',
        'bucketDeleteLifecycle',
        'bucketDeletePolicy',
        'bucketDeleteReplication',
        'bucketDeleteWebsite',
        'bucketGetCors',
        'bucketGetLifecycle',
        'bucketGetLocation',
        'bucketGetPolicy',
        'bucketGetReplication',
        'bucketGetVersioning',
        'bucketGetWebsite',
        'bucketPutCors',
        'bucketPutLifecycle',
        'bucketPutPolicy',
        'bucketPutReplication',
        'bucketPutVersioning',
        'bucketPutWebsite',
        'bucketPutLogging',
        'bucketGetLogging',
        'objectDeleteTagging',
        'objectGetTagging',
        'objectPutTagging',
        'objectPutLegalHold',
        'objectPutRetention',
    ],
    // response header to be sent when there are invalid
    // user metadata in the object's metadata
    invalidObjectUserMetadataHeader: 'x-amz-missing-meta',
    // Bucket specific queries supported by AWS that we do not currently support
    // these queries may or may not be supported at object level
    unsupportedBucketQueries: [],
    suppressedUtapiEventFields: ['object', 'location', 'versionId'],
    allowedUtapiEventFilterFields: ['operationId', 'location', 'account', 'user', 'bucket'],
    arrayOfAllowed: ['objectPutTagging', 'objectPutLegalHold', 'objectPutRetention'],
    allowedUtapiEventFilterStates: ['allow', 'deny'],
    // All tiers are accepted but restored the same way: the tier is not used
    allowedRestoreObjectRequestTierValues: ['Standard', 'Bulk', 'Expedited'],
    // Only STANDARD class is supported, but keep the option to override supported values for now.
    // This should be removed in CLDSRV-639.
    validStorageClasses: process.env.VALID_STORAGE_CLASSES?.split(',') || ['STANDARD'],
    // Cold locations named after the AWS archive storage classes, mapped to the AWS name:
    // standard S3 clients (AWS CLI, Veeam...) only accept the official storage class names.
    // Location names must match `^[a-z][a-z0-9-]+$` (management API), hence the hyphen.
    awsArchiveStorageClasses: new Map([
        ['glacier', 'GLACIER'],
        ['deep-archive', 'DEEP_ARCHIVE'],
    ]),
    lifecycleListing: {
        CURRENT_TYPE: 'current',
        NON_CURRENT_TYPE: 'noncurrent',
        ORPHAN_DM_TYPE: 'orphan',
    },
    multiObjectDeleteConcurrency: 50,
    maxScannedLifecycleListingEntries: 10000,
    overheadField: [
        'content-length',
        'owner-id',
        'versionId',
        'isNull',
        'isDeleteMarker',
        'x-amz-meta-scal-version-id',
        'bucketOwnerId',
    ],
    unsupportedSignatureChecksums: new Set([
        'STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER',
        'STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD',
        'STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER',
    ]),
    supportedSignatureChecksums: new Set([
        'UNSIGNED-PAYLOAD',
        'STREAMING-UNSIGNED-PAYLOAD-TRAILER',
        'STREAMING-AWS4-HMAC-SHA256-PAYLOAD',
    ]),
    // Content-Encoding element added by clients for V4 streaming uploads,
    // which is removed before storing the object, as AWS does. See:
    // https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-streaming.html
    awsChunkedContentEncoding: 'aws-chunked',
    ipv4Regex: /^(\d{1,3}\.){3}\d{1,3}(\/(3[0-2]|[12]?\d))?$/,
    ipv6Regex: /^([\da-f]{1,4}:){7}[\da-f]{1,4}$/i,
    // The AWS assumed Role resource type
    assumedRoleArnResourceType: 'assumed-role',
    // Session name of the backbeat lifecycle assumed role session.
    backbeatLifecycleSessionName: 'backbeat-lifecycle',
    actionsToConsiderAsObjectPut: ['initiateMultipartUpload', 'objectPutPart', 'completeMultipartUpload'],
    // if requester is not bucket owner, bucket policy actions should be denied with
    // MethodNotAllowed error
    onlyOwnerAllowed: [
        'bucketDeletePolicy',
        'bucketGetPolicy',
        'bucketPutPolicy',
        'bucketPutLogging',
        'bucketGetLogging',
    ],
    // Default window beyond which quota metrics are considered stale
    defaultQuotaMaxStalenessMS: 24 * 60 * 60 * 1000,
    // Rate limiting defaults
    rateLimitDefaultConfigCacheTTL: 30000, // 30 seconds
    rateLimitDefaultBurstCapacity: 1,
    rateLimitCleanupInterval: 10000, // 10 seconds
    // S3-compatible Scality locations excluded as CRR cascade targets: they use the
    // MultiBackend S3 path which bypasses putData/putMetadata routes, so loop detection
    // cannot fire on those destinations.
    crrCascadeBlockedLocationTypes: ['location-scality-ring-s3-v1', 'location-scality-artesca-s3-v1'],
    // Supported attributes for the GetObjectAttributes 'x-amz-optional-attributes' header.
    supportedGetObjectAttributes: new Set(['StorageClass', 'ObjectSize', 'ObjectParts', 'Checksum', 'ETag']),
    // Error names returned in CRR conflict responses of backbeat routes. They must
    // match the exception names of @scality/cloudserverclient, which is kept out of
    // runtime dependencies.
    crrConflictErrors: {
        VersionIdCollision: 'VersionIdCollisionException',
        StaleMicroVersionId: 'StaleMicroVersionIdException',
        MicroVersionIdAlreadyStored: 'MicroVersionIdAlreadyStoredException',
    },
};

constants.aclGroups = [constants.publicId, constants.allAuthedUsersId, constants.logId];
constants.aclPermissions = ['FULL_CONTROL', 'WRITE', 'WRITE_ACP', 'READ', 'READ_ACP'];

module.exports = constants;
