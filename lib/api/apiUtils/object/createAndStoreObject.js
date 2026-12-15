const async = require('async');
const { errors, errorInstances, s3middleware, storage } = require('@scality/arsenal');
const getMetaHeaders = s3middleware.userMetadata.getMetaHeaders;

const constants = require('../../../../constants');
const { data } = require('../../../data/wrapper');
const metadata = require('../../../metadata/wrapper');
const services = require('../../../services');
const { dataStore } = require('./storeObject');
const locationConstraintCheck = require('./locationConstraintCheck');
const { versioningPreprocessing, overwritingVersioning, decodeVID } = require('./versioning');
const removeAWSChunked = require('./removeAWSChunked');
const getReplicationInfo = require('./getReplicationInfo');
const { config } = require('../../../Config');
const validateWebsiteHeader = require('./websiteServing').validateWebsiteHeader;
const { isColdStorageClass } = require('./storageClass');
const {
    algorithms,
    defaultChecksumData,
    getChecksumDataFromHeaders,
    arsenalErrorFromChecksumError,
    validateXAmzContentSHA256,
    areChecksumsEnabled,
} = require('../integrity/validateChecksums');

const { externalBackends, versioningNotImplBackends } = constants;
const { getObjectTag } = storage.metadata.objectTag;

// Retries of a conditional metadata write after a concurrent write to the same key
const MAX_CONDITION_RETRIES = 3;
// Delay before the first retry: 5-10 ms, doubled at each retry
const CONDITION_RETRY_BASE_DELAY_MS = 10;

const externalVersioningErrorMessage =
    'We do not currently support putting a versioned object to a location-constraint of type Azure or GCP.';

/**
 * Validate and compute the checksum for a zero-size object body.
 * Verifies the SigV4 payload hash (x-amz-content-sha256) against the empty
 * body, then parses the checksum headers, validates the client-supplied digest
 * against the empty-body hash, sets metadataStoreParams.checksum on success, and
 * calls back with an error on mismatch or invalid headers.
 *
 * @param {object} headers - request headers
 * @param {object} metadataStoreParams - metadata params (checksum field set in-place)
 * @param {function} callback - (err) callback
 * @return {undefined}
 */
function zeroSizeBodyChecksumCheck(headers, metadataStoreParams, callback) {
    const contentSHA256Err = validateXAmzContentSHA256(headers, Buffer.alloc(0));
    if (contentSHA256Err) {
        return callback(arsenalErrorFromChecksumError(contentSHA256Err));
    }
    // Nothing is computed or stored when checksums are disabled, so a zero-byte
    // object ends up with no checksum metadata like every other object.
    if (!areChecksumsEnabled()) {
        return callback(null);
    }
    const checksumData = getChecksumDataFromHeaders(headers) || defaultChecksumData;
    if (checksumData.error) {
        return callback(arsenalErrorFromChecksumError(checksumData));
    }
    // For trailer format with zero decoded bytes, the trailer in the body is
    // never read (stream bypassed), so expected is always undefined here.
    // We still compute and store the empty-body hash for the announced algorithm.
    const { algorithm, expected } = checksumData;
    return Promise.resolve(algorithms[algorithm].digest(Buffer.alloc(0))).then(
        value => {
            if (expected !== undefined && expected !== value) {
                return callback(
                    errorInstances.BadDigest.customizeDescription(
                        `The ${algorithm.toUpperCase()} you specified did not match the calculated checksum.`,
                    ),
                );
            }
            // eslint-disable-next-line no-param-reassign
            metadataStoreParams.checksum = { algorithm, value, type: 'FULL_OBJECT' };
            return callback(null);
        },
        err => callback(err),
    );
}

function _storeInMDandDeleteData(
    bucketName,
    dataGetInfo,
    cipherBundle,
    metadataStoreParams,
    dataToDelete,
    log,
    requestMethod,
    callback,
) {
    services.metadataStoreObject(bucketName, dataGetInfo, cipherBundle, metadataStoreParams, (err, result) => {
        if (err) {
            return callback(err);
        }
        if (dataToDelete) {
            const newDataStoreName = Array.isArray(dataGetInfo) ? dataGetInfo[0].dataStoreName : null;
            return data.batchDelete(dataToDelete, requestMethod, newDataStoreName, log, err => callback(err, result));
        }
        return callback(null, result);
    });
}

/**
 * Set the parameters of a non-versioned metadata write that derive from the object
 * being replaced (undefined when there is none).
 *
 * @param {object} metadataStoreParams - params of services.metadataStoreObject
 * @param {object|undefined} objMD - metadata of the object being replaced
 * @return {undefined}
 */
function _setReplacedObjectParams(metadataStoreParams, objMD) {
    /* eslint-disable no-param-reassign */
    metadataStoreParams.creationTime = objMD ? objMD['creation-time'] || objMD['last-modified'] : undefined;
    metadataStoreParams.oldReplayId = objMD?.uploadId;
    metadataStoreParams.needOplogUpdate = objMD?.archive?.archiveInfo ? 's3:ReplaceArchivedObject' : undefined;
    /* eslint-enable no-param-reassign */
}

/**
 * Non-versioned bucket: write the metadata only if the object is still the one that was
 * read (objMD), or still absent, so that the data deleted afterwards is exactly the data
 * this write replaced. If another write landed in between, read the object again and
 * retry, up to MAX_CONDITION_RETRIES times, then fail with ServiceUnavailable.
 *
 * Falls back to the unconditional write when the backend returns no tag.
 *
 * @param {string} bucketName - bucket name
 * @param {BucketInfo} bucketMD - bucket metadata
 * @param {object|undefined} objMD - object metadata read before storing the data
 * @param {array} dataGetInfo - locations of the new data
 * @param {object} cipherBundle - server side encryption information
 * @param {object} metadataStoreParams - params of services.metadataStoreObject
 * @param {RequestLogger} log - logger
 * @param {string} requestMethod - request method, for data deletion
 * @param {function} callback - callback(err, result)
 * @return {undefined}
 */
function _storeInMDWithConditionAndDeleteData(
    bucketName,
    bucketMD,
    objMD,
    dataGetInfo,
    cipherBundle,
    metadataStoreParams,
    log,
    requestMethod,
    callback,
) {
    const { objectKey } = metadataStoreParams;
    const attempt = (currentMD, retries) => {
        const tag = getObjectTag(currentMD);
        return versioningPreprocessing(bucketName, bucketMD, objectKey, currentMD, log, (err, options) => {
            if (err) {
                return callback(err);
            }
            if (currentMD && tag === undefined) {
                log.debug('no metadata tag, writing without condition');
                return _storeInMDandDeleteData(bucketName, dataGetInfo, cipherBundle, metadataStoreParams,
                    options.dataToDelete, log, requestMethod, callback);
            }
            _setReplacedObjectParams(metadataStoreParams, currentMD);
            // eslint-disable-next-line no-param-reassign
            metadataStoreParams.conditions = currentMD ?
                [{ matches: objectKey, tag }] : [{ notExists: objectKey }];
            return _storeInMDandDeleteData(bucketName, dataGetInfo, cipherBundle, metadataStoreParams,
                options.dataToDelete, log, requestMethod, (err, result) => {
                    if (!err?.is?.PreconditionFailed) {
                        return callback(err, result);
                    }
                    if (retries >= MAX_CONDITION_RETRIES) {
                        log.error('concurrent writes: giving up conditional metadata write',
                            { bucketName, objectKey, retries });
                        // the write was refused: no metadata references the new data
                        return data.batchDelete(dataGetInfo, requestMethod, null, log,
                            () => callback(errors.ServiceUnavailable));
                    }
                    // Reads are served from committed state, while conditions are checked
                    // against in-flight writes too: reading at once would likely return the
                    // value the concurrent write is replacing. Wait for it to commit.
                    const delay = CONDITION_RETRY_BASE_DELAY_MS * 2 ** retries * (1 + Math.random()) / 2;
                    log.debug('concurrent write detected, reading object again',
                        { bucketName, objectKey, retries, delay });
                    return setTimeout(() => metadata.getObjectMD(bucketName, objectKey, {}, log, (err, newMD) => {
                        if (err && !err.is.NoSuchKey && !err.is.ObjNotFound) {
                            return callback(err);
                        }
                        return attempt(err ? undefined : newMD, retries + 1);
                    }), delay);
                });
        });
    };
    return attempt(objMD, 0);
}

/** createAndStoreObject - store data, store metadata, and delete old data
 * and old metadata as necessary
 * @param {string} bucketName - name of bucket
 * @param {BucketInfo} bucketMD - BucketInfo instance
 * @param {string} objectKey - name of object
 * @param {object} objMD - object metadata
 * @param {AuthInfo} authInfo - AuthInfo instance with requester's info
 * @param {string} canonicalID - user's canonical ID
 * @param {object} cipherBundle - cipher bundle that encrypts the data
 * @param {Request} request - http request object
 * @param {boolean} [isDeleteMarker] - whether creating a delete marker
 * @param {(object|null)} streamingV4Params - if v4 auth, object containing
 * accessKey, signatureFromRequest, region, scopeDate, timestamp, and
 * credentialScope (to be used for streaming v4 auth if applicable)
 * @param {(object|null)} overheadField - fields to be included in metadata overhead
 * @param {RequestLogger} log - logger instance
 * @param {string} originOp - Origin operation
 * @param {function} callback - callback function
 * @return {undefined} and call callback with (err, result) -
 * result.contentMD5 - content md5 of new object or version
 * result.versionId - unencrypted versionId returned by metadata
 */
function createAndStoreObject(
    bucketName,
    bucketMD,
    objectKey,
    objMD,
    authInfo,
    canonicalID,
    cipherBundle,
    request,
    isDeleteMarker,
    streamingV4Params,
    overheadField,
    log,
    originOp,
    callback,
) {
    const putVersionId = request.headers['x-scal-s3-version-id'];
    const isPutVersion = putVersionId || putVersionId === '';

    const size = isDeleteMarker ? 0 : request.parsedContentLength;
    // although the request method may actually be 'DELETE' if creating a
    // delete marker, for our purposes we consider this to be a 'PUT'
    // operation
    const requestMethod = 'PUT';
    const websiteRedirectHeader = request.headers['x-amz-website-redirect-location'];
    if (!validateWebsiteHeader(websiteRedirectHeader)) {
        const err = errors.InvalidRedirectLocation;
        log.debug(`invalid x-amz-website-redirect-location value ${websiteRedirectHeader}`, { error: err });
        return callback(err);
    }

    const metaHeaders = isDeleteMarker ? [] : getMetaHeaders(request.headers);
    if (metaHeaders instanceof Error) {
        log.debug('user metadata validation failed', {
            error: metaHeaders,
            method: 'createAndStoreObject',
        });
        return process.nextTick(() => callback(metaHeaders));
    }

    log.trace('meta headers', { metaHeaders, method: 'objectPut' });
    const objectKeyContext = {
        bucketName,
        owner: canonicalID,
        namespace: request.namespace,
        objectKey,
        metaHeaders,
        tagging: request.headers['x-amz-tagging'],
        isDeleteMarker,
    };
    // If the request was made with a pre-signed url, the x-amz-acl 'header'
    // might be in the query string rather than the actual headers so include
    // it here
    const headers = request.headers;
    if (request.query && request.query['x-amz-acl']) {
        headers['x-amz-acl'] = request.query['x-amz-acl'];
    }
    const metadataStoreParams = {
        objectKey,
        authInfo,
        metaHeaders,
        size,
        headers,
        isDeleteMarker,
        replicationInfo: getReplicationInfo({
            s3config: config,
            objKey: objectKey,
            bucketMD,
            isMD: false,
            objSize: size,
            authInfo,
        }),
        overheadField,
        log,
    };

    // For Azure BlobStorage API compatability
    // If an object already exists copy/repair creation-time
    // creation-time must remain static after an object is created
    //  --> EVEN FOR VERSIONS <--
    if (objMD) {
        if (objMD['creation-time']) {
            metadataStoreParams.creationTime = objMD['creation-time'];
        } else {
            // If creation-time is not set (for old objects)
            // fall back to the last modified and store it back to the db
            metadataStoreParams.creationTime = objMD['last-modified'];
        }
    }

    // Always set originOp
    metadataStoreParams.originOp = originOp;

    // Data stays in hot storage: the transition is triggered async from the oplog event
    if (!isDeleteMarker && !isPutVersion && isColdStorageClass(request.headers['x-amz-storage-class'])) {
        metadataStoreParams.amzStorageClass = request.headers['x-amz-storage-class'];
        metadataStoreParams.transitionInProgress = true;
    }

    if (!isDeleteMarker) {
        metadataStoreParams.contentType = request.headers['content-type'];
        metadataStoreParams.cacheControl = request.headers['cache-control'];
        metadataStoreParams.contentDisposition = request.headers['content-disposition'];
        metadataStoreParams.contentEncoding = removeAWSChunked(request.headers['content-encoding']);
        metadataStoreParams.expires = request.headers.expires;
        metadataStoreParams.tagging = request.headers['x-amz-tagging'];
        const defaultObjectLockConfiguration = bucketMD.getObjectLockConfiguration();
        if (defaultObjectLockConfiguration) {
            metadataStoreParams.defaultRetention = defaultObjectLockConfiguration;
        }
    }

    // if creating new delete marker and there is an existing object, copy
    // the object's location constraint metaheader to determine backend info
    if (isDeleteMarker && objMD) {
        // eslint-disable-next-line no-param-reassign
        request.headers[constants.objectLocationConstraintHeader] = objMD[constants.objectLocationConstraintHeader];
    }

    const backendInfoObj = locationConstraintCheck(request, null, bucketMD, log);
    if (backendInfoObj.err) {
        return process.nextTick(() => {
            callback(backendInfoObj.err);
        });
    }

    const backendInfo = backendInfoObj.backendInfo;
    const location = backendInfo.getControllingLocationConstraint();
    const locationType = backendInfoObj.defaultedToDataBackend ? location : config.getLocationConstraintType(location);
    metadataStoreParams.dataStoreName = location;

    if (versioningNotImplBackends[locationType]) {
        const vcfg = bucketMD.getVersioningConfiguration();
        const isVersionedObj = vcfg && vcfg.Status === 'Enabled';

        if (isVersionedObj) {
            log.debug(externalVersioningErrorMessage, { method: 'createAndStoreObject', error: errors.NotImplemented });
            return process.nextTick(() => {
                callback(errorInstances.NotImplemented.customizeDescription(externalVersioningErrorMessage));
            });
        }
    }

    if (objMD && objMD.uploadId) {
        metadataStoreParams.oldReplayId = objMD.uploadId;
    }

    if (authInfo.getCanonicalID() !== bucketMD.getOwner()) {
        metadataStoreParams.bucketOwnerId = bucketMD.getOwner();
    }

    if (isPutVersion && location === bucketMD.getLocationConstraint() && bucketMD.isIngestionBucket()) {
        // When restoring to OOB bucket, we cannot force the versionId of the object written to the
        // backend, and it is thus not match the versionId of the ingested object. Thus we add extra
        // user metadata to allow OOB to allow ingestion processor to "match" the (new) restored
        // object with the existing ingested object.
        objectKeyContext.metaHeaders['x-amz-meta-scal-version-id'] = putVersionId;
    }

    const dontSkipBackend = externalBackends;

    const mdOnlyHeader = request.headers['x-amz-meta-mdonly'];
    const mdOnlySize = request.headers['x-amz-meta-size'];

    return async.waterfall(
        [
            function storeData(next) {
                if (size === 0) {
                    if (!dontSkipBackend[locationType]) {
                        metadataStoreParams.contentMD5 = constants.emptyFileMd5;
                        // Delete markers are zero-byte versioned tombstones with
                        // no body, ETag, or checksum — skip checksum handling.
                        if (isDeleteMarker) {
                            return next(null, null, null, null);
                        }
                        return zeroSizeBodyChecksumCheck(request.headers, metadataStoreParams, err =>
                            next(err, null, null, null),
                        );
                    }

                    // Handle mdOnlyHeader as a metadata only operation. If
                    // the object in question is actually 0 byte or has a body size
                    // then handle normally.
                    if (mdOnlyHeader === 'true' && mdOnlySize > 0) {
                        log.debug('metadata only operation x-amz-meta-mdonly');
                        const md5 = request.headers['x-amz-meta-md5chksum']
                            ? Buffer.from(request.headers['x-amz-meta-md5chksum'], 'base64').toString('hex')
                            : null;
                        const numParts = request.headers['x-amz-meta-md5numparts'];
                        let _md5;
                        if (numParts === undefined) {
                            _md5 = md5;
                        } else {
                            _md5 = `${md5}-${numParts}`;
                        }
                        const versionId = request.headers['x-amz-meta-version-id'];
                        const dataGetInfo = {
                            key: objectKey,
                            dataStoreName: location,
                            dataStoreType: locationType,
                            dataStoreVersionId: versionId,
                            dataStoreMD5: _md5,
                        };
                        return next(null, dataGetInfo, _md5, null);
                    }
                }

                // A delete marker has no body and no checksum: an
                // x-amz-checksum-* header describes the request payload
                // (e.g. a multi-object delete XML).
                let checksums = { primary: null, secondary: null };
                if (!isDeleteMarker) {
                    const headerChecksum = areChecksumsEnabled() ? getChecksumDataFromHeaders(request.headers) : null;
                    if (headerChecksum && headerChecksum.error) {
                        return next(arsenalErrorFromChecksumError(headerChecksum));
                    }
                    checksums = { primary: headerChecksum || defaultChecksumData, secondary: null };
                }
                return dataStore(
                    objectKeyContext,
                    cipherBundle,
                    request,
                    size,
                    streamingV4Params,
                    backendInfo,
                    checksums,
                    log,
                    next,
                );
            },
            function processDataResult(dataGetInfo, calculatedHash, checksum, next) {
                if (dataGetInfo === null || dataGetInfo === undefined) {
                    return next(null, null);
                }
                // So that data retrieval information for MPU's and
                // regular puts are stored in the same data structure,
                // place the retrieval info here into a single element array
                const { key, dataStoreName, dataStoreType, dataStoreETag, dataStoreVersionId } = dataGetInfo;
                const prefixedDataStoreETag = dataStoreETag ? `1:${dataStoreETag}` : `1:${calculatedHash}`;
                const dataGetInfoArr = [
                    {
                        key,
                        size,
                        start: 0,
                        dataStoreName,
                        dataStoreType,
                        dataStoreETag: prefixedDataStoreETag,
                        dataStoreVersionId,
                    },
                ];
                if (cipherBundle) {
                    dataGetInfoArr[0].cryptoScheme = cipherBundle.cryptoScheme;
                    dataGetInfoArr[0].cipheredDataKey = cipherBundle.cipheredDataKey;
                }
                if (mdOnlyHeader === 'true') {
                    metadataStoreParams.size = mdOnlySize;
                    dataGetInfoArr[0].size = mdOnlySize;
                }
                metadataStoreParams.contentMD5 = calculatedHash;
                if (checksum) {
                    // eslint-disable-next-line no-param-reassign
                    checksum.type = 'FULL_OBJECT';
                    metadataStoreParams.checksum = checksum;
                }
                return next(null, dataGetInfoArr);
            },
            function getVersioningInfo(infoArr, next) {
                // if x-scal-s3-version-id header is specified, we overwrite the object/version metadata.
                if (isPutVersion) {
                    const options = overwritingVersioning(objMD, metadataStoreParams);
                    return process.nextTick(() => next(null, options, infoArr));
                }

                if (!bucketMD.isVersioningEnabled() && objMD?.archive?.archiveInfo) {
                    // Ensure we trigger a "delete" event in the oplog for the previously archived object
                    metadataStoreParams.needOplogUpdate = 's3:ReplaceArchivedObject';
                }

                return versioningPreprocessing(
                    bucketName,
                    bucketMD,
                    metadataStoreParams.objectKey,
                    objMD,
                    log,
                    (err, options) => {
                        if (err) {
                            // TODO: check AWS error when user requested a specific
                            // version before any versions have been put
                            const logLvl = err.is.BadRequest ? 'debug' : 'error';
                            log[logLvl]('error getting versioning info', {
                                error: err,
                                method: 'versioningPreprocessing',
                            });
                        }

                        const location = infoArr?.[0]?.dataStoreName;
                        if (location === bucketMD.getLocationConstraint() && bucketMD.isIngestionBucket()) {
                            // If the object is being written to the "ingested" storage location, keep the same
                            // versionId for consistency and to avoid creating an extra version when it gets
                            // ingested
                            const backendVersionId = decodeVID(infoArr[0].dataStoreVersionId);
                            if (!(backendVersionId instanceof Error)) {
                                options.versionId = backendVersionId; // eslint-disable-line no-param-reassign
                            }
                        }

                        return next(err, options, infoArr);
                    },
                );
            },
            function storeMDAndDeleteData(options, infoArr, next) {
                if (!isPutVersion && !bucketMD.getVersioningConfiguration()) {
                    return _storeInMDWithConditionAndDeleteData(
                        bucketName,
                        bucketMD,
                        objMD,
                        infoArr,
                        cipherBundle,
                        metadataStoreParams,
                        log,
                        requestMethod,
                        next,
                    );
                }
                metadataStoreParams.versionId = options.versionId;
                metadataStoreParams.versioning = options.versioning;
                metadataStoreParams.isNull = options.isNull;
                metadataStoreParams.deleteNullKey = options.deleteNullKey;

                if (options.extraMD) {
                    Object.assign(metadataStoreParams, options.extraMD);
                }

                return _storeInMDandDeleteData(
                    bucketName,
                    infoArr,
                    cipherBundle,
                    metadataStoreParams,
                    options.dataToDelete,
                    log,
                    requestMethod,
                    next,
                );
            },
        ],
        callback,
    );
}

module.exports = createAndStoreObject;
