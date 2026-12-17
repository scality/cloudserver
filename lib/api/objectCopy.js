const async = require('async');

const { errors, errorInstances, jsutil, versioning, s3middleware, s3routes, storage } = require('@scality/arsenal');
const { validateObjectKeyLength } = s3routes.routesUtils;
const getMetaHeaders = s3middleware.userMetadata.getMetaHeaders;
const { backendUtils } = storage.data.external;
const validateHeaders = s3middleware.validateConditionalHeaders;

const constants = require('../../constants');
const collectCorsHeaders = require('../utilities/collectCorsHeaders');
const aclUtils = require('../utilities/aclUtils');
const locationConstraintCheck = require('./apiUtils/object/locationConstraintCheck');
const {
    checkQueryVersionId,
    versioningPreprocessing,
    decodeVID,
    locationSupportsVersioning,
} = require('./apiUtils/object/versioning');
const getReplicationInfo = require('./apiUtils/object/getReplicationInfo');
const { data } = require('../data/wrapper');
const services = require('../services');
const { pushMetric } = require('../utapi/utilities');
const removeFromCommaSeparatedList = require('../utilities/removeFromCommaSeparatedList');
const { standardMetadataValidateBucketAndObj } = require('../metadata/metadataUtils');
const { checkPullReplicationReadOnly } = require('./apiUtils/bucket/pullReplication');
const validateWebsiteHeader = require('./apiUtils/object/websiteServing').validateWebsiteHeader;
const { config } = require('../Config');
const monitoring = require('../utilities/monitoringHandler');
const { isColdStorageClass, validateStorageClass } = require('./apiUtils/object/storageClass');
const { getObjectSSEConfiguration } = require('./apiUtils/bucket/bucketEncryption');
const { setExpirationHeaders } = require('./apiUtils/object/expirationHeaders');
const { verifyColdObjectAvailable } = require('./apiUtils/object/coldStorage');
const { setSSEHeaders } = require('./apiUtils/object/sseHeaders');
const { overwritesSource, setSourceMasterKey } = require('./apiUtils/object/sourceMasterKey');
const { updateEncryption } = require('./apiUtils/bucket/updateEncryption');
const { initializeInternalLogRequestQueue, queueInternalLogRequest } = require('../utilities/serverAccessLogger');
const {
    algorithms,
    arsenalErrorFromChecksumError,
    getCopyObjectChecksumAlgorithm,
    areChecksumsEnabled,
} = require('./apiUtils/integrity/validateChecksums');
const ChecksumTransform = require('../auth/streamingV4/ChecksumTransform');
const ChecksumWritable = require('../auth/streamingV4/ChecksumWritable');
const { buildSourcePartsStream } = require('./apiUtils/object/sourceChecksum');
const kms = require('../kms/wrapper');

const versionIdUtils = versioning.VersionID;
const locationHeader = constants.objectLocationConstraintHeader;
const versioningNotImplBackends = constants.versioningNotImplBackends;
const externalVersioningErrorMessage =
    'We do not currently support putting a versioned object to a location-constraint of type AWS or Azure or GCP.';

/**
 * Compute the prior data locations that are orphaned.
 *
 * @param {Array} dataToDelete - prior data locations from versioningPreprocessing
 * @param {Array} newDataGetInfo - new data locations stored in the new metadata
 * @returns {Array|null} orphaned entries to batchDelete, or null if none
 */
function _orphanedDataLocations(dataToDelete, newDataGetInfo) {
    // Identity is (dataStoreName, key): the same key under a different
    // dataStoreName points to a different backend slot, so the old slot
    // is an orphan even when the key string collides. dataStoreName is a
    // location-constraint name (never contains '|'), so the delimiter is
    // unambiguous.

    // We need to normalize to support old legacy location names.
    const normalize = loc => (typeof loc === 'string' ? { key: loc } : loc);
    const locId = loc => {
        const n = normalize(loc);
        return `${n.dataStoreName}|${n.key}`;
    };
    const newIds = new Set((newDataGetInfo || []).map(locId));
    const orphans = (dataToDelete || []).filter(loc => !newIds.has(locId(loc)));
    return orphans.length > 0 ? orphans : null;
}

/**
 * Tell whether the data must be rewritten to get the destination's encryption:
 * the destination is encrypted, and the source data is not encrypted or is
 * encrypted under another master key; or the destination is not encrypted, and
 * the source data is. Encrypted data without a master key ID counts as
 * encrypted under another key.
 *
 * @param {Array} dataLocator - source data locations, with the source master key
 * @param {object|null} serverSideEncryption - SSE config for the destination
 * @param {object} log - request logger
 * @returns {boolean} true if the data must be rewritten
 */
function _mustRewriteData(dataLocator, serverSideEncryption, log) {
    if (!serverSideEncryption || !serverSideEncryption.algorithm) {
        return dataLocator.some(location => location.cipheredDataKey);
    }
    const masterKeyId = serverSideEncryption.configuredMasterKeyId || serverSideEncryption.masterKeyId;
    return dataLocator.some(
        location => !location.cipheredDataKey || !kms.isSameMasterKey(location.masterKeyId, masterKeyId, log),
    );
}

/**
 * Tell whether data.copyObject would have the external backend copy encrypted
 * data as it is to a destination that is not encrypted. The copy would have no
 * data key, so its data could not be read.
 *
 * @param {object[]} dataLocator - source data locations
 * @param {object|null} serverSideEncryption - destination encryption
 * @param {string} sourceLocationConstraintName - source location
 * @param {string} destLocationConstraintName - destination location
 * @param {BucketInfo} sourceBucketMD - source bucket metadata
 * @param {BucketInfo} destBucketMD - destination bucket metadata
 * @returns {boolean} true if the backend copy would lose the data key
 */
function _backendCopyLosesDataKey(
    dataLocator,
    serverSideEncryption,
    sourceLocationConstraintName,
    destLocationConstraintName,
    sourceBucketMD,
    destBucketMD,
) {
    return (
        config.backends.data === 'multiple' &&
        !serverSideEncryption &&
        dataLocator.some(location => location.cipheredDataKey) &&
        backendUtils.externalBackendCopy(
            config,
            sourceLocationConstraintName,
            destLocationConstraintName,
            sourceBucketMD,
            destBucketMD,
        )
    );
}

/**
 * Decide whether the destination's checksum needs to be recomputed by
 * streaming the source bytes through a ChecksumTransform.
 *
 * @param {object} headers - request headers
 * @param {object} sourceObjMD - source object metadata
 * @returns {boolean}
 */
function _shouldRecomputeChecksum(headers, sourceObjMD) {
    if (!areChecksumsEnabled()) {
        return false;
    }
    const requestedAlgo = headers['x-amz-checksum-algorithm']?.toLowerCase();
    if (
        sourceObjMD.checksum?.checksumType === 'FULL_OBJECT' &&
        (!requestedAlgo || requestedAlgo === sourceObjMD.checksum.checksumAlgorithm)
    ) {
        return false;
    }
    return true;
}

/**
 * Pick the checksum algorithm to write on CopyObject. Defaults to CRC64NVME when the source object has no checksum.
 *
 * @param {string|null} requestedAlgo - validated request algorithm
 * @param {object} sourceObjMD - source object metadata
 * @returns {string}
 */
function _getCopyObjectChecksumAlgorithm(requestedAlgo, sourceObjMD) {
    return requestedAlgo || sourceObjMD.checksum?.checksumAlgorithm || 'crc64nvme';
}

/**
 * Recompute the destination's checksum by streaming the source bytes through
 * a checksum stream. When the bytes don't have to move (copy-to-self, same
 * location, same encryption, not versioned) the source is GET'ed solely to compute the
 * new digest via a ChecksumWritable sink; the bytes are then discarded and the
 * existing data location is reused — only cloudserver's metadata is updated.
 * Otherwise the source is piped through a ChecksumTransform into a single put.
 * With checksums turned off, the source is piped straight into the put and no
 * checksum is stored.
 *
 * @param {object} log - request logger
 * @param {object} request - HTTP request
 * @param {string|null} requestedAlgo - client-requested algorithm, lowercase
 * @param {object} sourceObjMD - source object metadata
 * @param {Array} dataLocator - ordered source parts
 * @param {boolean} sourceIsDestination - source key == destination key
 * @param {boolean} isVersionedObj - destination bucket has versioning enabled
 * @param {boolean} mustRewriteData - the data must be rewritten to get the destination's encryption
 * @param {object} storeMetadataParams - mutable carrier for destination metadata
 * @param {object} destObjMD - existing destination object metadata
 * @param {object} destBucketMD - destination bucket metadata
 * @param {object} serverSideEncryption - SSE config for the destination
 * @param {object} dataStoreContext - context passed to data.put
 * @param {object} backendInfoDest - backend info for the destination
 * @param {function} next - waterfall callback
 * @return {undefined}
 */
function _recomputeChecksumAndStore(
    log,
    request,
    requestedAlgo,
    sourceObjMD,
    dataLocator,
    sourceIsDestination,
    isVersionedObj,
    mustRewriteData,
    storeMetadataParams,
    destObjMD,
    destBucketMD,
    serverSideEncryption,
    dataStoreContext,
    backendInfoDest,
    next,
) {
    const algoName = _getCopyObjectChecksumAlgorithm(requestedAlgo, sourceObjMD);
    const wrapChecksumErr = err => Object.assign(err, { checksumStream: { algorithm: algoName } });

    // Copy-to-self where the bytes don't have to move (same location, same
    // encryption, not versioned): GET the source into a ChecksumWritable to compute
    // the new digest, discard the bytes, and reuse the existing data locations.
    // No PUT, no DELETE — only the metadata gets updated.
    if (sourceIsDestination && storeMetadataParams.locationMatch && !mustRewriteData && !isVersionedObj) {
        log.debug('computing checksum on copy-to-self without rewriting data', {
            algorithm: algoName,
            size: storeMetadataParams.size,
        });
        const sourceStream = buildSourcePartsStream(dataLocator, log);
        const checksumSink = new ChecksumWritable(algoName, log);
        const finish = jsutil.once(err => {
            if (err) {
                sourceStream.destroy(err);
                checksumSink.destroy(err);
                if (request.sourceServerAccessLog) {
                    // eslint-disable-next-line no-param-reassign
                    request.sourceServerAccessLog.error = err;
                }
                return next(err, destBucketMD);
            }
            // eslint-disable-next-line no-param-reassign
            storeMetadataParams.checksum = {
                algorithm: algoName,
                value: checksumSink.digest,
                type: 'FULL_OBJECT',
            };
            return next(null, storeMetadataParams, dataLocator, destObjMD, serverSideEncryption, destBucketMD);
        });
        sourceStream.once('error', finish);
        checksumSink.once('error', err => finish(wrapChecksumErr(err)));
        checksumSink.once('finish', () => finish());
        sourceStream.pipe(checksumSink);
        return undefined;
    }

    // Stream source bytes through a ChecksumTransform and write them out as a single put.
    log.debug('recomputing checksum on CopyObject', { algorithm: algoName, size: storeMetadataParams.size });
    const sourceStream = buildSourcePartsStream(dataLocator, log);
    const checksumStream = areChecksumsEnabled() ? new ChecksumTransform(algoName, undefined, false, log) : null;
    const done = jsutil.once((err, results) => {
        if (err) {
            sourceStream.destroy(err);
            checksumStream?.destroy(err);
            if (request.sourceServerAccessLog) {
                // eslint-disable-next-line no-param-reassign
                request.sourceServerAccessLog.error = err;
            }
            return next(err, destBucketMD);
        }
        return next(null, storeMetadataParams, results, destObjMD, serverSideEncryption, destBucketMD);
    });
    sourceStream.once('error', done);
    if (checksumStream) {
        checksumStream.once('error', err => done(wrapChecksumErr(err)));
        sourceStream.pipe(checksumStream);
    }
    const doPut = cipherBundle =>
        data.put(
            cipherBundle,
            checksumStream || sourceStream,
            storeMetadataParams.size,
            dataStoreContext,
            backendInfoDest,
            log,
            (err, dataRetrievalInfo, hashedStream) => {
                if (err) {
                    return done(err);
                }
                if (checksumStream) {
                    // eslint-disable-next-line no-param-reassign
                    storeMetadataParams.checksum = {
                        algorithm: algoName,
                        value: checksumStream.digest,
                        type: 'FULL_OBJECT',
                    };
                }
                // Prefix the part number like createAndStoreObject does, so
                // partNumber-based reads see the copy as a single-part object.
                const dataStoreETag = dataRetrievalInfo.dataStoreETag || hashedStream?.completedHash;
                const putResult = {
                    key: dataRetrievalInfo.key,
                    size: storeMetadataParams.size,
                    start: 0,
                    dataStoreName: dataRetrievalInfo.dataStoreName,
                    dataStoreType: dataRetrievalInfo.dataStoreType,
                    dataStoreETag: dataStoreETag ? `1:${dataStoreETag}` : undefined,
                    dataStoreVersionId: dataRetrievalInfo.dataStoreVersionId,
                };
                if (cipherBundle) {
                    putResult.cryptoScheme = cipherBundle.cryptoScheme;
                    putResult.cipheredDataKey = cipherBundle.cipheredDataKey;
                }
                return done(null, [putResult]);
            },
        );
    if (serverSideEncryption?.algorithm) {
        return kms.createCipherBundle(serverSideEncryption, log, (err, cipherBundle) => {
            if (err) {
                return done(err);
            }
            return doPut(cipherBundle);
        });
    }
    return doPut(null);
}

/**
 * Tell whether the copy replaces its own source in the same location, without
 * keeping the source as another version.
 *
 * @param {boolean} sourceIsDestination - source key == destination key
 * @param {object} storeMetadataParams - destination metadata params
 * @param {BucketInfo} destBucketMD - destination bucket metadata
 * @returns {boolean} true if the copy replaces its source in place
 */
function _isInPlaceCopy(sourceIsDestination, storeMetadataParams, destBucketMD) {
    return overwritesSource(sourceIsDestination, destBucketMD) && storeMetadataParams.locationMatch;
}

/**
 * On a location without versioning (Azure, GCP, or a location whose details
 * set supportsVersioning to false), return the encryption that a self-copy
 * without SSE headers, in a bucket without default encryption, keeps from the
 * source.
 *
 * A copy gets the encryption that a PutObject with the same headers would get,
 * so on other locations this self-copy decrypts the data. On a location
 * without versioning, the self-copy would write the unencrypted data under the
 * name that holds the source's data on the backend, and replace it. The object
 * metadata stores the data key on each data location, and a GET decrypts the
 * data with that data key. The self-copy writes the data first and the
 * metadata second. Between the two writes, a GET would return garbage. If the
 * metadata write failed, every GET of the object would return garbage from
 * then on.
 *
 * So, on such a location, the self-copy does not follow the PutObject rule:
 * it keeps the data and its encryption, as the data locations record it, and
 * updates only the metadata. The object stays encrypted, although the request
 * asks for no encryption.
 *
 * @param {object[]} dataLocator - source data locations, with the source master key
 * @param {boolean} sourceIsDestination - source key == destination key
 * @param {object} storeMetadataParams - destination metadata params
 * @param {BucketInfo} destBucketMD - destination bucket metadata
 * @returns {object|null} the source's encryption ({ algorithm, masterKeyId }),
 * or null if the copy is not a self-copy on such a location, or if the
 * source's data is not encrypted
 */
function _sourceEncryptionKeptInPlace(dataLocator, sourceIsDestination, storeMetadataParams, destBucketMD) {
    if (
        config.backends.data !== 'multiple' ||
        !_isInPlaceCopy(sourceIsDestination, storeMetadataParams, destBucketMD)
    ) {
        return null;
    }
    if (locationSupportsVersioning(storeMetadataParams.dataStoreName)) {
        return null;
    }
    const encryptedLocation = dataLocator.find(location => location.cipheredDataKey && location.algorithm);
    if (!encryptedLocation) {
        return null;
    }
    return { algorithm: encryptedLocation.algorithm, masterKeyId: encryptedLocation.masterKeyId };
}

/**
 * Preps metadata to be saved (based on copy or replace request header)
 * @param {object} request - request
 * @param {object} sourceObjMD - object md of source object
 * @param {object} headers - request headers
 * @param {boolean} sourceIsDestination - whether or not source is same as
 * destination
 * @param {AuthInfo} authInfo - authInfo from Vault
 * @param {string} objectKey - destination key name
 * @param {object} sourceBucketMD - bucket metadata of source bucket
 * @param {object} destBucketMD - bucket metadata of bucket being copied to
 * @param {string} sourceVersionId - versionId of source object for copy
 * @param {object} log - logger object
 * @return {object}
 * - (storeMetadataParams
 * - sourceLocationConstraintName {string} - location type of the source
 * - OR error
 */
function _prepMetadata(
    request,
    sourceObjMD,
    headers,
    sourceIsDestination,
    authInfo,
    objectKey,
    sourceBucketMD,
    destBucketMD,
    sourceVersionId,
    log,
) {
    let whichMetadata = headers['x-amz-metadata-directive'];
    // Default is COPY
    whichMetadata = whichMetadata === undefined ? 'COPY' : whichMetadata;
    if (whichMetadata !== 'COPY' && whichMetadata !== 'REPLACE') {
        return { error: errors.InvalidArgument };
    }
    let whichTagging = headers['x-amz-tagging-directive'];
    // Default is COPY
    whichTagging = whichTagging === undefined ? 'COPY' : whichTagging;
    if (whichTagging !== 'COPY' && whichTagging !== 'REPLACE') {
        return { error: errorInstances.InvalidArgument.customizeDescription('Unknown tagging directive') };
    }
    const overrideMetadata = {};
    if (headers['x-amz-server-side-encryption']) {
        overrideMetadata['x-amz-server-side-encryption'] = headers['x-amz-server-side-encryption'];
    }
    if (headers['x-amz-storage-class']) {
        overrideMetadata['x-amz-storage-class'] = headers['x-amz-storage-class'];
    }
    if (headers['x-amz-website-redirect-location']) {
        overrideMetadata['x-amz-website-redirect-location'] = headers['x-amz-website-redirect-location'];
    }
    const retentionHeaders = headers['x-amz-object-lock-mode'] && headers['x-amz-object-lock-retain-until-date'];
    const legalHoldHeader = headers['x-amz-object-lock-legal-hold'];
    if ((retentionHeaders || legalHoldHeader) && !destBucketMD.isObjectLockEnabled()) {
        return {
            error: errorInstances.InvalidRequest.customizeDescription('Bucket is missing ObjectLockConfiguration'),
        };
    }
    // Cannot copy from same source and destination if no MD
    // changed and no source version id. A checksum-algorithm header is NOT a
    // change here: AWS rejects a COPY-directive self-copy regardless of any
    // requested checksum (verified). Recomputing a checksum in place requires
    // MetadataDirective=REPLACE, which is a metadata change and so is allowed.
    if (
        sourceIsDestination &&
        whichMetadata === 'COPY' &&
        Object.keys(overrideMetadata).length === 0 &&
        !sourceVersionId
    ) {
        return {
            error: errorInstances.InvalidRequest.customizeDescription(
                'This copy request is illegal because it is trying to copy an object to itself without changing ' +
                    "the object's metadata, storage class, website redirect location or encryption attributes.",
            ),
        };
    }
    // If COPY, pull all x-amz-meta keys/values from source object
    // Otherwise, pull all x-amz-meta keys/values from request headers
    const userMetadata = whichMetadata === 'COPY' ? getMetaHeaders(sourceObjMD) : getMetaHeaders(headers);
    if (userMetadata instanceof Error) {
        log.debug('user metadata validation failed', {
            error: userMetadata,
            method: 'objectCopy',
        });
        return { error: userMetadata };
    }
    // If metadataDirective is:
    // - 'COPY' and source object has a location constraint in its metadata
    // we use the bucket destination location constraint
    if (whichMetadata === 'COPY' && userMetadata[locationHeader] && destBucketMD.getLocationConstraint()) {
        userMetadata[locationHeader] = destBucketMD.getLocationConstraint();
    }
    const backendInfoObjSource = locationConstraintCheck(request, sourceObjMD, sourceBucketMD, log);
    if (backendInfoObjSource.err) {
        return { error: backendInfoObjSource.err };
    }
    const sourceLocationConstraintName = backendInfoObjSource.controllingLC;

    const backendInfoObjDest = locationConstraintCheck(request, userMetadata, destBucketMD, log);
    if (backendInfoObjDest.err) {
        return { error: backendInfoObjDest.err };
    }
    const destLocationConstraintName = backendInfoObjDest.controllingLC;

    // If location constraint header is not included, locations match
    const locationMatch = sourceLocationConstraintName === destLocationConstraintName;

    // If tagging directive is REPLACE but you don't specify any
    // tags in the request, the destination object will
    // not have any tags.
    // If tagging directive is COPY but the source object does not have tags,
    // the destination object will not have any tags.
    let tagging;
    let taggingCopy;
    if (whichTagging === 'COPY') {
        taggingCopy = sourceObjMD.tags || {};
    } else {
        tagging = headers['x-amz-tagging'] || '';
    }

    // If COPY, pull the necessary headers from source object
    // Otherwise, pull them from request headers
    const headersToStoreSource = whichMetadata === 'COPY' ? sourceObjMD : headers;

    const storeMetadataParams = {
        objectKey,
        log,
        headers,
        authInfo,
        metaHeaders: userMetadata,
        size: sourceObjMD['content-length'],
        contentType: headersToStoreSource['content-type'],
        contentMD5: sourceObjMD['content-md5'],
        cacheControl: headersToStoreSource['cache-control'],
        contentDisposition: headersToStoreSource['content-disposition'],
        // The source value may hold a separator left behind by an older
        // aws-chunked removal, such as 'gzip,'
        contentEncoding: removeFromCommaSeparatedList(
            headersToStoreSource['content-encoding'],
            constants.awsChunkedContentEncoding,
            '',
        ),
        contentLanguage: headersToStoreSource['content-language'],
        dataStoreName: destLocationConstraintName,
        expires: headersToStoreSource.expires,
        overrideMetadata,
        lastModifiedDate: new Date().toJSON(),
        tagging,
        taggingCopy,
        replicationInfo: getReplicationInfo({
            s3config: config,
            objKey: objectKey,
            bucketMD: destBucketMD,
            isMD: false,
            objSize: sourceObjMD['content-length'],
        }),
        locationMatch,
        originOp: 's3:ObjectCreated:Copy',
    };

    // Data stays in hot storage: the transition is triggered async from the oplog event.
    // The storage class itself is already carried over through overrideMetadata.
    if (isColdStorageClass(headers['x-amz-storage-class'])) {
        storeMetadataParams.transitionInProgress = true;
    }

    const defaultRetentionConfig = destBucketMD.getObjectLockConfiguration();
    if (defaultRetentionConfig && !legalHoldHeader) {
        storeMetadataParams.defaultRetention = defaultRetentionConfig;
    }

    if (areChecksumsEnabled() && sourceObjMD.checksum && !_shouldRecomputeChecksum(headers, sourceObjMD)) {
        storeMetadataParams.checksum = {
            algorithm: sourceObjMD.checksum.checksumAlgorithm,
            value: sourceObjMD.checksum.checksumValue,
            type: sourceObjMD.checksum.checksumType,
        };
    }

    // In case whichMetadata === 'REPLACE' but contentType is undefined in copy
    // request headers, make sure to keep the original header instead
    if (!storeMetadataParams.contentType) {
        storeMetadataParams.contentType = sourceObjMD['content-type'];
    }

    if (authInfo.getCanonicalID() !== destBucketMD.getOwner()) {
        storeMetadataParams.bucketOwnerId = destBucketMD.getOwner();
    }

    return { storeMetadataParams, sourceLocationConstraintName, backendInfoDest: backendInfoObjDest.backendInfo };
}

/**
 * PUT Object Copy in the requested bucket.
 * @param {AuthInfo} authInfo - Instance of AuthInfo class with
 * requester's info
 * @param {request} request - request object given by router,
 *                            includes normalized headers
 * @param {string} sourceBucket - name of source bucket for object copy
 * @param {string} sourceObject - name of source object for object copy
 * @param {string} sourceVersionId - versionId of source object for copy,
 * as sent by the client
 * @param {object} log - the log request
 * @param {function} callback - final callback to call with the result
 * @return {undefined}
 */
function objectCopy(authInfo, request, sourceBucket, sourceObject, sourceVersionId, log, callback) {
    log.debug('processing request', { method: 'objectCopy' });
    const destBucketName = request.bucketName;
    const destObjectKey = request.objectKey;

    const keyLengthError = validateObjectKeyLength(destObjectKey, config.objectKeyByteLimit);
    if (keyLengthError) {
        return callback(keyLengthError);
    }
    const decodedVersionId = sourceVersionId ? decodeVID(sourceVersionId) : undefined;
    if (decodedVersionId instanceof Error) {
        log.trace('invalid copy source versionId', {
            versionId: sourceVersionId,
            error: decodedVersionId,
        });
        return callback(decodedVersionId);
    }

    const sourceIsDestination = destBucketName === sourceBucket && destObjectKey === sourceObject;
    const valGetParams = {
        authInfo,
        bucketName: sourceBucket,
        objectKey: sourceObject,
        versionId: decodedVersionId,
        getDeleteMarker: true,
        // Same action as the one authorized by Vault for the source
        requestType: decodedVersionId ? 'objectGetVersion' : 'objectGet',
        /**
         * Authorization will first check the target object, with an objectPut
         * action. But in this context, the source object metadata is still
         * unknown. In the context of quotas, to know the number of bytes that
         * are being written, we explicitly enable the quota evaluation logic
         * during the objectGet action instead.
         */
        checkQuota: true,
        request,
        // The request targets the destination, the bucket policy must be
        // evaluated against the source, with its version ID as sent
        policyTarget: { bucketName: sourceBucket, objectKey: sourceObject, versionId: sourceVersionId },
    };
    const valPutParams = {
        authInfo,
        bucketName: destBucketName,
        objectKey: destObjectKey,
        requestType: 'objectPut',
        checkQuota: false,
        request,
    };
    const dataStoreContext = {
        bucketName: destBucketName,
        owner: authInfo.getCanonicalID(),
        namespace: request.namespace,
        objectKey: destObjectKey,
    };
    const websiteRedirectHeader = request.headers['x-amz-website-redirect-location'];
    const responseHeaders = {};
    // Master key recorded on the source locations, before this copy replaces it
    // with the master key in the object metadata
    let recordedMasterKeyId;
    // Source's encryption that a self-copy without SSE keeps on a location
    // without versioning
    let keptSourceEncryption = null;

    const storageClassError = validateStorageClass(request.headers);
    if (storageClassError) {
        log.trace('invalid storage-class header');
        monitoring.promMetrics('PUT', destBucketName, storageClassError.code, 'copyObject');
        return callback(storageClassError);
    }
    if (!validateWebsiteHeader(websiteRedirectHeader)) {
        const err = errors.InvalidRedirectLocation;
        log.debug(`invalid x-amz-website-redirect-location value ${websiteRedirectHeader}`, { error: err });
        monitoring.promMetrics('PUT', destBucketName, err.code, 'copyObject');
        return callback(err);
    }
    // Check the grant headers before the copy: the ACL is parsed only after
    // the data is written.
    if (!aclUtils.checkGrantHeaderValidity(request.headers)) {
        log.trace('invalid acl header');
        monitoring.promMetrics('PUT', destBucketName, 400, 'copyObject');
        return callback(errors.InvalidArgument);
    }
    const { error: checksumAlgoErr, algorithm: requestedAlgo } = areChecksumsEnabled()
        ? getCopyObjectChecksumAlgorithm(request.headers)
        : { error: null, algorithm: null };
    if (checksumAlgoErr) {
        const err = arsenalErrorFromChecksumError(checksumAlgoErr);
        log.debug('invalid x-amz-checksum-algorithm', { error: checksumAlgoErr });
        monitoring.promMetrics('PUT', destBucketName, err.code, 'copyObject');
        return callback(err);
    }
    const queryContainsVersionId = checkQueryVersionId(request.query);
    if (queryContainsVersionId instanceof Error) {
        return callback(queryContainsVersionId);
    }
    return async.waterfall(
        [
            function checkDestAuth(next) {
                return standardMetadataValidateBucketAndObj(
                    valPutParams,
                    request.actionImplicitDenies,
                    log,
                    (err, destBucketMD, destObjMD) =>
                        updateEncryption(
                            err,
                            destBucketMD,
                            destObjMD,
                            destObjectKey,
                            log,
                            { skipObject: true },
                            (err, destBucketMD, destObjMD) => {
                                if (err) {
                                    log.debug('error validating put part of request', { error: err });
                                    return next(err, destBucketMD);
                                }
                                const flag = destBucketMD.hasDeletedFlag() || destBucketMD.hasTransientFlag();
                                if (flag) {
                                    log.trace('deleted flag or transient flag on destination bucket', { flag });
                                    return next(errors.NoSuchBucket);
                                }
                                const sinkError = checkPullReplicationReadOnly(destBucketMD);
                                if (sinkError) {
                                    return next(sinkError, destBucketMD);
                                }
                                return next(null, destBucketMD, destObjMD);
                            },
                        ),
                );
            },
            function checkSourceAuthorization(destBucketMD, destObjMD, next) {
                return standardMetadataValidateBucketAndObj(
                    {
                        ...valGetParams,
                        destObjMD,
                        serverAccessLogOptions: { copySource: true },
                    },
                    request.actionImplicitDenies,
                    log,
                    (err, sourceBucketMD, sourceObjMD) => {
                        if (err) {
                            log.debug('error validating get part of request', { error: err });
                            // eslint-disable-next-line no-param-reassign
                            request.sourceServerAccessLog && (request.sourceServerAccessLog.error = err);
                            return next(err, null, destBucketMD);
                        }
                        if (!sourceObjMD) {
                            const err = decodedVersionId ? errors.NoSuchVersion : errors.NoSuchKey;
                            log.debug('no source object', { sourceObject });
                            // eslint-disable-next-line no-param-reassign
                            request.sourceServerAccessLog && (request.sourceServerAccessLog.error = err);
                            return next(err, null, destBucketMD);
                        }
                        // check if object data is in a cold storage
                        const coldErr = verifyColdObjectAvailable(sourceObjMD);
                        if (coldErr) {
                            // eslint-disable-next-line no-param-reassign
                            request.sourceServerAccessLog && (request.sourceServerAccessLog.error = coldErr);
                            return next(coldErr, null);
                        }
                        if (sourceObjMD.isDeleteMarker) {
                            log.debug('delete marker on source object', { sourceObject });
                            let err;
                            if (decodedVersionId) {
                                err = errorInstances.InvalidRequest.customizeDescription(
                                    'The source of a copy request may not specifically ' +
                                        'refer to a delete marker by version id.',
                                );
                            } else {
                                // if user specifies a key in a versioned source bucket
                                // without specifying a version, and the object has
                                // a delete marker, return NoSuchKey
                                err = errors.NoSuchKey;
                            }
                            // eslint-disable-next-line no-param-reassign
                            request.sourceServerAccessLog && (request.sourceServerAccessLog.error = err);
                            return next(err, destBucketMD);
                        }
                        const sourceSize = parseInt(sourceObjMD['content-length'], 10);
                        if (sourceSize > constants.maximumAllowedUploadSize && !config.bypassMaxPutObjectSize) {
                            log.debug('copy source object too large', { sourceSize });
                            const err = errorInstances.InvalidRequest.customizeDescription(
                                'The specified copy source is larger than the maximum ' +
                                    `allowable size for a copy source: ${constants.maximumAllowedUploadSize}`,
                            );
                            if (request.sourceServerAccessLog) {
                                // eslint-disable-next-line no-param-reassign
                                request.sourceServerAccessLog.error = err;
                            }
                            return next(err, destBucketMD);
                        }
                        const headerValResult = validateHeaders(
                            request.headers,
                            sourceObjMD['last-modified'],
                            sourceObjMD['content-md5'],
                        );
                        if (headerValResult.error) {
                            request.sourceServerAccessLog &&
                                // eslint-disable-next-line no-param-reassign
                                (request.sourceServerAccessLog.error = errors.PreconditionFailed);
                            return next(errors.PreconditionFailed, destBucketMD);
                        }
                        const {
                            storeMetadataParams,
                            error: metadataError,
                            sourceLocationConstraintName,
                            backendInfoDest,
                        } = _prepMetadata(
                            request,
                            sourceObjMD,
                            request.headers,
                            sourceIsDestination,
                            authInfo,
                            destObjectKey,
                            sourceBucketMD,
                            destBucketMD,
                            decodedVersionId,
                            log,
                        );
                        if (metadataError) {
                            // eslint-disable-next-line no-param-reassign
                            request.sourceServerAccessLog && (request.sourceServerAccessLog.error = metadataError);
                            return next(metadataError, destBucketMD);
                        }
                        if (storeMetadataParams.metaHeaders) {
                            dataStoreContext.metaHeaders = storeMetadataParams.metaHeaders;
                        }

                        storeMetadataParams.overheadField = constants.overheadField;

                        let dataLocator;
                        // If 0 byte object just set dataLocator to empty array
                        if (!sourceObjMD.location) {
                            dataLocator = [];
                        } else {
                            // To provide for backwards compatibility before
                            // md-model-version 2, need to handle cases where
                            // objMD.location is just a string
                            dataLocator = Array.isArray(sourceObjMD.location)
                                ? sourceObjMD.location
                                : [{ key: sourceObjMD.location }];
                        }

                        // Also read when the metadata says the object is not
                        // encrypted: a self-copy without SSE removes the
                        // encryption from the metadata but keeps the data
                        // encrypted.
                        recordedMasterKeyId = dataLocator.find(location => location.masterKeyId)?.masterKeyId;
                        if (sourceObjMD['x-amz-server-side-encryption']) {
                            for (let i = 0; i < dataLocator.length; i++) {
                                dataLocator[i].masterKeyId = sourceObjMD['x-amz-server-side-encryption-aws-kms-key-id'];
                                dataLocator[i].algorithm = sourceObjMD['x-amz-server-side-encryption'];
                            }
                        }

                        // If the destination key already exists
                        if (destObjMD) {
                            // Re-use creation-time if we can
                            if (destObjMD['creation-time']) {
                                storeMetadataParams.creationTime = destObjMD['creation-time'];
                                // Otherwise fallback to last-modified
                            } else {
                                storeMetadataParams.creationTime = destObjMD['last-modified'];
                            }
                            // If this is a new key, create a new timestamp
                        } else {
                            storeMetadataParams.creationTime = new Date().toJSON();
                        }

                        return next(
                            null,
                            storeMetadataParams,
                            dataLocator,
                            sourceBucketMD,
                            destBucketMD,
                            destObjMD,
                            sourceLocationConstraintName,
                            backendInfoDest,
                            sourceObjMD,
                        );
                    },
                );
            },
            function getSSEConfiguration(
                storeMetadataParams,
                dataLocator,
                sourceBucketMD,
                destBucketMD,
                destObjMD,
                sourceLocationConstraintName,
                backendInfoDest,
                sourceObjMD,
                next,
            ) {
                getObjectSSEConfiguration(request.headers, destBucketMD, log, (err, sseConfig) => {
                    if (!sseConfig) {
                        keptSourceEncryption = _sourceEncryptionKeptInPlace(
                            dataLocator,
                            sourceIsDestination,
                            storeMetadataParams,
                            destBucketMD,
                        );
                    }
                    const serverSideEncryption = sseConfig || keptSourceEncryption;
                    return next(
                        err,
                        storeMetadataParams,
                        dataLocator,
                        sourceBucketMD,
                        destBucketMD,
                        destObjMD,
                        sourceLocationConstraintName,
                        backendInfoDest,
                        serverSideEncryption,
                        sourceObjMD,
                    );
                });
            },
            function checkSourceMasterKey(
                storeMetadataParams,
                dataLocator,
                sourceBucketMD,
                destBucketMD,
                destObjMD,
                sourceLocationConstraintName,
                backendInfoDest,
                serverSideEncryption,
                sourceObjMD,
                next,
            ) {
                const forward = () =>
                    next(
                        null,
                        storeMetadataParams,
                        dataLocator,
                        sourceBucketMD,
                        destBucketMD,
                        destObjMD,
                        sourceLocationConstraintName,
                        backendInfoDest,
                        serverSideEncryption,
                        sourceObjMD,
                    );
                // The master key in the object metadata may not be the one the
                // data is encrypted with: until CLDSRV-910, a self-copy to another
                // master key changed only the metadata and left the data encrypted
                // under the old one. When this copy rewrites such data, it decrypts
                // it with the wrong key and deletes the original. Before rewriting,
                // decrypt one part of the data with the master key in the metadata,
                // then the one recorded on the locations, then the destination's,
                // and use the first whose result matches the part's MD5; fail the
                // copy if none does.
                // Each key tried costs a read of the part and a KMS call, so only
                // objects that can be in this state are checked. A self-copy that
                // does not rewrite the data is the only write that records a master
                // key on the locations, so objects without one are skipped.
                if (
                    !recordedMasterKeyId ||
                    !overwritesSource(sourceIsDestination, destBucketMD) ||
                    !dataLocator.some(location => location.cipheredDataKey) ||
                    (storeMetadataParams.locationMatch &&
                        !_mustRewriteData(dataLocator, serverSideEncryption, log) &&
                        !_shouldRecomputeChecksum(request.headers, sourceObjMD))
                ) {
                    return forward();
                }
                const objectMasterKeyId = dataLocator[0].masterKeyId;
                const destMasterKeyId =
                    serverSideEncryption?.configuredMasterKeyId || serverSideEncryption?.masterKeyId;
                return setSourceMasterKey(
                    dataLocator,
                    dataLocator,
                    { objectMasterKeyId, recordedMasterKeyId, destMasterKeyId },
                    { bucketName: destBucketName, objectKey: destObjectKey },
                    log,
                    err => {
                        if (err) {
                            if (request.sourceServerAccessLog) {
                                // eslint-disable-next-line no-param-reassign
                                request.sourceServerAccessLog.error = err;
                            }
                            return next(err, destBucketMD);
                        }
                        // The copy keeps the data, so the metadata must name
                        // the master key that decrypts it.
                        if (keptSourceEncryption) {
                            keptSourceEncryption.masterKeyId = dataLocator[0].masterKeyId;
                        }
                        return forward();
                    },
                );
            },
            function goGetData(
                storeMetadataParams,
                dataLocator,
                sourceBucketMD,
                destBucketMD,
                destObjMD,
                sourceLocationConstraintName,
                backendInfoDest,
                serverSideEncryption,
                sourceObjMD,
                next,
            ) {
                const vcfg = destBucketMD.getVersioningConfiguration();
                const isVersionedObj = vcfg && vcfg.Status === 'Enabled';
                const destLocationConstraintName = storeMetadataParams.dataStoreName;
                const mustRewriteData = _mustRewriteData(dataLocator, serverSideEncryption, log);
                const shouldRecomputeChecksum = _shouldRecomputeChecksum(request.headers, sourceObjMD);
                let destLocationConstraintType;
                if (config.backends.data === 'multiple') {
                    destLocationConstraintType = config.getLocationConstraintType(destLocationConstraintName);
                }
                // skip if source and dest and location constraint the same,
                // versioning is not enabled and the data keeps its encryption,
                // unless we need to recompute a checksum (which requires
                // streaming the bytes through us).
                if (
                    _isInPlaceCopy(sourceIsDestination, storeMetadataParams, destBucketMD) &&
                    !mustRewriteData &&
                    !shouldRecomputeChecksum
                ) {
                    return next(null, storeMetadataParams, dataLocator, destObjMD, serverSideEncryption, destBucketMD);
                }

                // also skip if 0 byte object, unless location constraint is an
                // external backend and differs from source, in which case put
                // metadata to backend
                if (
                    destLocationConstraintType &&
                    versioningNotImplBackends[destLocationConstraintType] &&
                    isVersionedObj
                ) {
                    log.debug(externalVersioningErrorMessage, {
                        method: 'multipleBackendGateway',
                        error: errors.NotImplemented,
                    });
                    return next(
                        errorInstances.NotImplemented.customizeDescription(externalVersioningErrorMessage),
                        destBucketMD,
                    );
                }
                if (dataLocator.length === 0) {
                    const finishZeroByte = () => {
                        if (
                            !storeMetadataParams.locationMatch &&
                            destLocationConstraintType &&
                            constants.externalBackends[destLocationConstraintType]
                        ) {
                            return data.put(
                                null,
                                null,
                                storeMetadataParams.size,
                                dataStoreContext,
                                backendInfoDest,
                                log,
                                (error, objectRetrievalInfo) => {
                                    if (error) {
                                        return next(error, destBucketMD);
                                    }
                                    const putResult = {
                                        key: objectRetrievalInfo.key,
                                        dataStoreName: objectRetrievalInfo.dataStoreName,
                                        dataStoreType: objectRetrievalInfo.dataStoreType,
                                        size: storeMetadataParams.size,
                                    };
                                    return next(
                                        null,
                                        storeMetadataParams,
                                        [putResult],
                                        destObjMD,
                                        serverSideEncryption,
                                        destBucketMD,
                                    );
                                },
                            );
                        }
                        return next(
                            null,
                            storeMetadataParams,
                            dataLocator,
                            destObjMD,
                            serverSideEncryption,
                            destBucketMD,
                        );
                    };
                    if (shouldRecomputeChecksum) {
                        // No bytes to stream, but AWS still writes the empty-bytes digest of the chosen algorithm.
                        const algoName = _getCopyObjectChecksumAlgorithm(requestedAlgo, sourceObjMD);
                        return Promise.resolve(algorithms[algoName].digest(Buffer.alloc(0))).then(
                            digest => {
                                // eslint-disable-next-line no-param-reassign
                                storeMetadataParams.checksum = {
                                    algorithm: algoName,
                                    value: digest,
                                    type: 'FULL_OBJECT',
                                };
                                return finishZeroByte();
                            },
                            err => {
                                log.error('failed to compute empty checksum digest', {
                                    algorithm: algoName,
                                    error: err,
                                });
                                return next(errors.InternalError, destBucketMD);
                            },
                        );
                    }
                    return finishZeroByte();
                }
                // Streaming the data through us also decrypts it.
                if (
                    shouldRecomputeChecksum ||
                    _backendCopyLosesDataKey(
                        dataLocator,
                        serverSideEncryption,
                        sourceLocationConstraintName,
                        destLocationConstraintName,
                        sourceBucketMD,
                        destBucketMD,
                    )
                ) {
                    return _recomputeChecksumAndStore(
                        log,
                        request,
                        requestedAlgo,
                        sourceObjMD,
                        dataLocator,
                        sourceIsDestination,
                        isVersionedObj,
                        mustRewriteData,
                        storeMetadataParams,
                        destObjMD,
                        destBucketMD,
                        serverSideEncryption,
                        dataStoreContext,
                        backendInfoDest,
                        next,
                    );
                }
                const originalIdentityImpDenies = request.actionImplicitDenies;
                // eslint-disable-next-line no-param-reassign
                delete request.actionImplicitDenies;
                return data.copyObject(
                    request,
                    sourceLocationConstraintName,
                    storeMetadataParams,
                    dataLocator,
                    dataStoreContext,
                    backendInfoDest,
                    sourceBucketMD,
                    destBucketMD,
                    serverSideEncryption,
                    log,
                    (err, results) => {
                        // eslint-disable-next-line no-param-reassign
                        request.actionImplicitDenies = originalIdentityImpDenies;
                        if (err) {
                            // eslint-disable-next-line no-param-reassign
                            request.sourceServerAccessLog && (request.sourceServerAccessLog.error = err);
                            return next(err, destBucketMD);
                        }
                        return next(null, storeMetadataParams, results, destObjMD, serverSideEncryption, destBucketMD);
                    },
                );
            },
            function getVersioningInfo(
                storeMetadataParams,
                destDataGetInfoArr,
                destObjMD,
                serverSideEncryption,
                destBucketMD,
                next,
            ) {
                if (!destBucketMD.isVersioningEnabled() && destObjMD?.archive?.archiveInfo) {
                    // Ensure we trigger a "delete" event in the oplog for the previously archived object
                    // eslint-disable-next-line no-param-reassign
                    storeMetadataParams.needOplogUpdate = 's3:ReplaceArchivedObject';
                }
                return versioningPreprocessing(
                    destBucketName,
                    destBucketMD,
                    destObjectKey,
                    destObjMD,
                    log,
                    (err, options) => {
                        if (err) {
                            log.debug('error processing versioning info', { error: err });
                            return next(err, null, destBucketMD);
                        }

                        const location = destDataGetInfoArr?.[0]?.dataStoreName;
                        if (location === destBucketMD.getLocationConstraint() && destBucketMD.isIngestionBucket()) {
                            // If the object is being written to the "ingested" storage location, keep the same
                            // versionId for consistency and to avoid creating an extra version when it gets
                            // ingested
                            const backendVersionId = decodeVID(destDataGetInfoArr[0].dataStoreVersionId);
                            if (!(backendVersionId instanceof Error)) {
                                options.versionId = backendVersionId; // eslint-disable-line no-param-reassign
                            }
                        }

                        // eslint-disable-next-line no-param-reassign
                        storeMetadataParams.versionId = options.versionId;
                        // eslint-disable-next-line no-param-reassign
                        storeMetadataParams.versioning = options.versioning;
                        // eslint-disable-next-line no-param-reassign
                        storeMetadataParams.isNull = options.isNull;
                        if (options.extraMD) {
                            Object.assign(storeMetadataParams, options.extraMD);
                        }
                        const dataToDelete = _orphanedDataLocations(options.dataToDelete, destDataGetInfoArr);
                        return next(
                            null,
                            storeMetadataParams,
                            destDataGetInfoArr,
                            destObjMD,
                            serverSideEncryption,
                            destBucketMD,
                            dataToDelete,
                        );
                    },
                );
            },
            function storeNewMetadata(
                storeMetadataParams,
                destDataGetInfoArr,
                destObjMD,
                serverSideEncryption,
                destBucketMD,
                dataToDelete,
                next,
            ) {
                if (destObjMD && destObjMD.uploadId) {
                    // eslint-disable-next-line no-param-reassign
                    storeMetadataParams.oldReplayId = destObjMD.uploadId;
                }

                return services.metadataStoreObject(
                    destBucketName,
                    destDataGetInfoArr,
                    serverSideEncryption,
                    storeMetadataParams,
                    (err, result) => {
                        if (err) {
                            log.debug('error storing new metadata', { error: err });
                            return next(err, null, destBucketMD);
                        }
                        const sourceObjSize = storeMetadataParams.size;
                        const destObjPrevSize =
                            destObjMD && destObjMD['content-length'] !== undefined ? destObjMD['content-length'] : null;

                        setExpirationHeaders(responseHeaders, {
                            lifecycleConfig: destBucketMD.getLifecycleConfiguration(),
                            objectParams: {
                                key: destObjectKey,
                                date: result.lastModified,
                                tags: result.tags,
                            },
                        });

                        return next(
                            null,
                            dataToDelete,
                            result,
                            destBucketMD,
                            storeMetadataParams,
                            serverSideEncryption,
                            sourceObjSize,
                            destObjPrevSize,
                        );
                    },
                );
            },
            function deleteExistingData(
                dataToDelete,
                storingNewMdResult,
                destBucketMD,
                storeMetadataParams,
                serverSideEncryption,
                sourceObjSize,
                destObjPrevSize,
                next,
            ) {
                if (dataToDelete) {
                    const newDataStoreName = storeMetadataParams.dataStoreName;
                    return data.batchDelete(dataToDelete, request.method, newDataStoreName, log, err => {
                        if (err) {
                            // if error, log the error and move on as it is not
                            // relevant to the client as the client's
                            // object already succeeded putting data, metadata
                            log.error('error deleting existing data', { error: err });
                        }
                        next(
                            null,
                            storingNewMdResult,
                            destBucketMD,
                            storeMetadataParams,
                            serverSideEncryption,
                            sourceObjSize,
                            destObjPrevSize,
                        );
                    });
                }
                return next(
                    null,
                    storingNewMdResult,
                    destBucketMD,
                    storeMetadataParams,
                    serverSideEncryption,
                    sourceObjSize,
                    destObjPrevSize,
                );
            },
        ],
        (
            err,
            storingNewMdResult,
            destBucketMD,
            storeMetadataParams,
            serverSideEncryption,
            sourceObjSize,
            destObjPrevSize,
        ) => {
            const corsHeaders = collectCorsHeaders(request.headers.origin, request.method, destBucketMD);

            // Store full object size for server access logs
            if (request.serverAccessLog) {
                // eslint-disable-next-line no-param-reassign
                request.serverAccessLog.objectSize = sourceObjSize;
            }

            // Initialize the queue for internal log request logging
            initializeInternalLogRequestQueue(request);
            // Queue the source-side access log (REST.COPY.OBJECT_GET)
            queueInternalLogRequest(request, {
                operation: 'REST.COPY.OBJECT_GET',
                sourceBucket,
                sourceObject,
                objectSize: sourceObjSize || null,
            });

            if (err) {
                monitoring.promMetrics('PUT', destBucketName, err.code, 'copyObject');
                return callback(err, null, corsHeaders);
            }
            let checksumXml = '';
            const checksum = storeMetadataParams?.checksum;
            const checksumAlgo = checksum && algorithms[checksum.algorithm];
            if (checksum && checksumAlgo) {
                checksumXml =
                    `<${checksumAlgo.xmlTag}>${checksum.value}</${checksumAlgo.xmlTag}>` +
                    `<ChecksumType>${checksum.type}</ChecksumType>`;
            } else if (checksum) {
                log.error('unknown checksum algorithm in source object metadata', { algorithm: checksum.algorithm });
            }
            const xml = [
                '<?xml version="1.0" encoding="UTF-8"?>',
                '<CopyObjectResult>',
                '<LastModified>',
                new Date(storingNewMdResult.lastModified).toISOString(),
                '</LastModified>',
                '<ETag>&quot;',
                storeMetadataParams.contentMD5,
                '&quot;</ETag>',
                checksumXml,
                '</CopyObjectResult>',
            ].join('');
            const additionalHeaders = corsHeaders || {};
            if (serverSideEncryption) {
                setSSEHeaders(
                    additionalHeaders,
                    serverSideEncryption.algorithm,
                    serverSideEncryption.configuredMasterKeyId || serverSideEncryption.masterKeyId,
                );
            }
            if (decodedVersionId) {
                additionalHeaders['x-amz-copy-source-version-id'] = versionIdUtils.encode(decodedVersionId);
            }
            const isVersioned = storingNewMdResult && storingNewMdResult.versionId;
            if (isVersioned) {
                additionalHeaders['x-amz-version-id'] = versionIdUtils.encode(storingNewMdResult.versionId);
            }

            Object.assign(responseHeaders, additionalHeaders);

            // Only pre-existing non-versioned objects get 0 all others use 1
            const numberOfObjects = !isVersioned && destObjPrevSize !== null ? 0 : 1;

            pushMetric('copyObject', log, {
                authInfo,
                canonicalID: destBucketMD.getOwner(),
                bucket: destBucketName,
                keys: [destObjectKey],
                newByteLength: sourceObjSize,
                oldByteLength: isVersioned ? null : destObjPrevSize,
                location: storeMetadataParams.dataStoreName,
                versionId: isVersioned ? storingNewMdResult.versionId : undefined,
                numberOfObjects,
            });
            monitoring.promMetrics(
                'PUT',
                destBucketName,
                '200',
                'copyObject',
                sourceObjSize,
                destObjPrevSize,
                isVersioned,
            );
            // Add expiration header if lifecycle enabled
            return callback(null, xml, responseHeaders);
        },
    );
}

module.exports = objectCopy;
// Exposed for unit testing only.
module.exports._orphanedDataLocations = _orphanedDataLocations;
module.exports._mustRewriteData = _mustRewriteData;
