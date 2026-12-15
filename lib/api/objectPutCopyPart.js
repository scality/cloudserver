const async = require('async');
const { errors, errorInstances, versioning, s3middleware, models, jsutil } = require('arsenal');
const validateHeaders = s3middleware.validateConditionalHeaders;

const collectCorsHeaders = require('../utilities/collectCorsHeaders');
const constants = require('../../constants');
const { data } = require('../data/wrapper');
const locationConstraintCheck = require('./apiUtils/object/locationConstraintCheck');
const metadata = require('../metadata/wrapper');
const { pushMetric } = require('../utapi/utilities');
const services = require('../services');
const setUpCopyLocator = require('./apiUtils/object/setUpCopyLocator');
const { standardMetadataValidateBucketAndObj } = require('../metadata/metadataUtils');
const monitoring = require('../utilities/monitoringHandler');
const { verifyColdObjectAvailable } = require('./apiUtils/object/coldStorage');
const { validateQuotas } = require('./apiUtils/quotas/quotaUtils');
const { setSSEHeaders } = require('./apiUtils/object/sseHeaders');
const { decodeVID } = require('./apiUtils/object/versioning');
const { overwritesSource, setSourceMasterKey } = require('./apiUtils/object/sourceMasterKey');
const { initializeInternalLogRequestQueue, queueInternalLogRequest } = require('../utilities/serverAccessLogger');
const { algorithms, areChecksumsEnabled } = require('./apiUtils/integrity/validateChecksums');
const { buildSourcePartsStream, computeChecksumFromDataLocator } = require('./apiUtils/object/sourceChecksum');
const { config } = require('../Config');
const kms = require('../kms/wrapper');
const ChecksumTransform = require('../auth/streamingV4/ChecksumTransform');

const versionIdUtils = versioning.VersionID;
const { BackendInfo } = models;

const skipError = new Error('skip');

function _shouldRecomputeChecksum(request, sourceChecksum, algo) {
    if (!areChecksumsEnabled()) {
        return false;
    }
    if (request.headers['x-amz-copy-source-range']) {
        return true;
    }
    return !(
        sourceChecksum &&
        sourceChecksum.checksumType === 'FULL_OBJECT' &&
        sourceChecksum.checksumAlgorithm === algo
    );
}

/**
 * Copy a part and calculate its checksum in a single streaming pass.
 *
 * @param {Array} dataLocator - ordered (range-adjusted) source parts
 * @param {number} size - copied part size in bytes
 * @param {object|null} sse - server-side encryption config for the dest MPU
 * @param {string} destLocationConstraint - destination MPU location constraint
 * @param {object} dataStoreContext - destination object data-store context
 * @param {string} algo - checksum algorithm to compute
 * @param {object} log - request logger
 * @param {function} cb - cb(err, { locations, totalHash, checksum })
 * @return {undefined}
 */
function _copyPartStreamingWithChecksum(
    dataLocator,
    size,
    sse,
    destLocationConstraint,
    dataStoreContext,
    algo,
    log,
    cb,
) {
    log.debug('recomputing checksum on UploadPartCopy', { algorithm: algo, size });
    const wrapChecksumErr = err => Object.assign(err, { checksumStream: { algorithm: algo } });
    const backendInfo = new BackendInfo(config, destLocationConstraint);
    const sourceStream = buildSourcePartsStream(dataLocator, log);
    const checksumStream = new ChecksumTransform(algo, undefined, false, log);
    const done = jsutil.once((err, result) => {
        if (err) {
            sourceStream.destroy(err);
            checksumStream.destroy(err);
            return cb(err);
        }
        return cb(null, result);
    });
    sourceStream.once('error', done);
    checksumStream.once('error', err => done(wrapChecksumErr(err)));
    sourceStream.pipe(checksumStream);
    const doPut = cipherBundle =>
        data.put(
            cipherBundle,
            checksumStream,
            size,
            dataStoreContext,
            backendInfo,
            log,
            (err, dataRetrievalInfo, hashedStream) => {
                if (err) {
                    return done(err);
                }
                const location = {
                    key: dataRetrievalInfo.key,
                    dataStoreName: dataRetrievalInfo.dataStoreName,
                    dataStoreETag: hashedStream.completedHash,
                    size,
                };
                if (cipherBundle) {
                    location.sseCryptoScheme = cipherBundle.cryptoScheme;
                    location.sseCipheredDataKey = cipherBundle.cipheredDataKey;
                    location.sseAlgorithm = cipherBundle.algorithm;
                    location.sseMasterKeyId = cipherBundle.masterKeyId;
                }
                return done(null, {
                    locations: [location],
                    totalHash: hashedStream.completedHash,
                    checksum: { algorithm: algo, value: checksumStream.digest },
                });
            },
        );
    if (sse && sse.algorithm) {
        return kms.createCipherBundle(sse, log, (err, cipherBundle) => {
            if (err) {
                return done(err);
            }
            return doPut(cipherBundle);
        });
    }
    return doPut(null);
}

/**
 * PUT Part Copy during a multipart upload.
 * @param {AuthInfo} authInfo - Instance of AuthInfo class with
 * requester's info
 * @param {request} request - request object given by router,
 *                            includes normalized headers
 * @param {string} sourceBucket - name of source bucket for object copy
 * @param {string} sourceObject - name of source object for object copy
 * @param {string} sourceVersionId - versionId of the source object for
 * copy, as sent by the client
 * @param {object} log - the request logger
 * @param {function} callback - final callback to call with the result
 * @return {undefined}
 */
function objectPutCopyPart(authInfo, request, sourceBucket, sourceObject, sourceVersionId, log, callback) {
    log.debug('processing request', { method: 'objectPutCopyPart' });
    const destBucketName = request.bucketName;
    const destObjectKey = request.objectKey;
    const mpuBucketName = `${constants.mpuBucketPrefix}${destBucketName}`;
    const decodedVersionId = sourceVersionId ? decodeVID(sourceVersionId) : undefined;
    if (decodedVersionId instanceof Error) {
        log.trace('invalid copy source versionId', {
            versionId: sourceVersionId,
            error: decodedVersionId,
        });
        monitoring.promMetrics('PUT', destBucketName, 400, 'putObjectCopyPart');
        return callback(decodedVersionId);
    }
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

    const partNumber = Number.parseInt(request.query.partNumber, 10);
    // AWS caps partNumbers at 10,000
    if (partNumber > 10000 || !Number.isInteger(partNumber) || partNumber < 1) {
        monitoring.promMetrics('PUT', destBucketName, 400, 'putObjectCopyPart');
        return callback(errors.InvalidArgument);
    }
    // We pad the partNumbers so that the parts will be sorted
    // in numerical order
    const paddedPartNumber = `000000${partNumber}`.substr(-5);
    // Note that keys in the query object retain their case, so
    // request.query.uploadId must be called with that exact
    // capitalization
    const {
        query: { uploadId },
    } = request;

    const valPutParams = {
        authInfo,
        bucketName: destBucketName,
        objectKey: destObjectKey,
        requestType: 'objectPutPart',
        checkQuota: false,
        request,
    };

    // For validating the request at the MPU, the params are the same
    // as validating for the destination bucket except additionally need
    // the uploadId and splitter.
    // Also, requestType is 'putPart or complete'
    const valMPUParams = Object.assign(
        {
            uploadId,
            splitter: constants.splitter,
        },
        valPutParams,
    );
    valMPUParams.requestType = 'putPart or complete';

    const dataStoreContext = {
        bucketName: destBucketName,
        owner: authInfo.getCanonicalID(),
        namespace: request.namespace,
        objectKey: destObjectKey,
        partNumber: paddedPartNumber,
        uploadId,
        enableQuota: true,
    };
    const sourceIsDestination = destBucketName === sourceBucket && destObjectKey === sourceObject;
    // Source locations as stored, and the master key recorded on them:
    // setUpCopyLocator then sets the master key in the object metadata and the
    // copied byte range on the locations themselves
    let sourceLocations;
    let recordedMasterKeyId;

    return async.waterfall(
        [
            function checkDestAuth(next) {
                return standardMetadataValidateBucketAndObj(
                    valPutParams,
                    request.actionImplicitDenies,
                    log,
                    (err, destBucketMD) => {
                        if (err) {
                            log.debug('error validating authorization for destination bucket', { error: err });
                            return next(err, destBucketMD);
                        }
                        const flag = destBucketMD.hasDeletedFlag() || destBucketMD.hasTransientFlag();
                        if (flag) {
                            log.trace('deleted flag or transient flag on destination bucket', { flag });
                            return next(errors.NoSuchBucket);
                        }
                        return next(null, destBucketMD);
                    },
                );
            },
            function checkSourceAuthorization(destBucketMD, next) {
                return standardMetadataValidateBucketAndObj(
                    {
                        ...valGetParams,
                        serverAccessLogOptions: { copySource: true },
                    },
                    request.actionImplicitDenies,
                    log,
                    (err, sourceBucketMD, sourceObjMD) => {
                        if (err) {
                            log.debug('error validating get part of request', { error: err });
                            // eslint-disable-next-line no-param-reassign
                            request.sourceServerAccessLog && (request.sourceServerAccessLog.error = err);
                            return next(err, destBucketMD);
                        }
                        if (!sourceObjMD) {
                            log.debug('no source object', { sourceObject });
                            const err = decodedVersionId ? errors.NoSuchVersion : errors.NoSuchKey;
                            // eslint-disable-next-line no-param-reassign
                            request.sourceServerAccessLog && (request.sourceServerAccessLog.error = err);
                            return next(err, destBucketMD);
                        }
                        let sourceLocationConstraintName = sourceObjMD.dataStoreName;
                        // for backwards compatibility before storing dataStoreName
                        // TODO: handle in objectMD class
                        if (
                            !sourceLocationConstraintName &&
                            sourceObjMD.location[0] &&
                            sourceObjMD.location[0].dataStoreName
                        ) {
                            sourceLocationConstraintName = sourceObjMD.location[0].dataStoreName;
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
                                // without specifying a version, and the object has a
                                // delete marker, return NoSuchKey
                                err = errors.NoSuchKey;
                            }
                            // eslint-disable-next-line no-param-reassign
                            request.sourceServerAccessLog && (request.sourceServerAccessLog.error = err);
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
                        sourceLocations = Array.isArray(sourceObjMD.location)
                            ? sourceObjMD.location.map(location => ({ ...location }))
                            : [];
                        recordedMasterKeyId = sourceLocations.find(location => location.masterKeyId)?.masterKeyId;
                        const copyLocator = setUpCopyLocator(
                            sourceObjMD,
                            request.headers['x-amz-copy-source-range'],
                            log,
                        );
                        if (copyLocator.error) {
                            // eslint-disable-next-line no-param-reassign
                            request.sourceServerAccessLog && (request.sourceServerAccessLog.error = copyLocator.error);
                            return next(copyLocator.error, destBucketMD);
                        }
                        let sourceVerId;
                        // If specific version requested, include copy source
                        // version id in response. Include in request by default
                        // if versioning is enabled or suspended.
                        if (sourceBucketMD.getVersioningConfiguration() || decodedVersionId) {
                            if (sourceObjMD.isNull || !sourceObjMD.versionId) {
                                sourceVerId = 'null';
                            } else {
                                sourceVerId = versionIdUtils.encode(sourceObjMD.versionId);
                            }
                        }
                        return next(
                            null,
                            copyLocator.dataLocator,
                            destBucketMD,
                            copyLocator.copyObjectSize,
                            sourceVerId,
                            sourceLocationConstraintName,
                            sourceObjMD,
                        );
                    },
                );
            },
            function _validateQuotas(
                dataLocator,
                destBucketMD,
                copyObjectSize,
                sourceVerId,
                sourceLocationConstraintName,
                sourceObjMD,
                next,
            ) {
                return validateQuotas(
                    request,
                    destBucketMD,
                    request.accountQuotas,
                    valPutParams.requestType,
                    request.apiMethod,
                    sourceObjMD?.['content-length'] || 0,
                    false,
                    log,
                    err =>
                        next(
                            err,
                            dataLocator,
                            destBucketMD,
                            copyObjectSize,
                            sourceVerId,
                            sourceLocationConstraintName,
                            sourceObjMD,
                        ),
                );
            },
            // get MPU shadow bucket to get splitter based on MD version
            function getMpuShadowBucket(
                dataLocator,
                destBucketMD,
                copyObjectSize,
                sourceVerId,
                sourceLocationConstraintName,
                sourceObjMD,
                next,
            ) {
                return metadata.getBucket(mpuBucketName, log, (err, mpuBucket) => {
                    // TODO: move to `.is` once BKTCLT-9 is done and bumped in Cloudserver
                    if (err && err.NoSuchBucket) {
                        return next(errors.NoSuchUpload);
                    }
                    if (err) {
                        log.error('error getting the shadow mpu bucket', {
                            error: err,
                            method: 'objectPutCopyPart::metadata.getBucket',
                        });
                        return next(err);
                    }
                    let splitter = constants.splitter;
                    if (mpuBucket.getMdBucketModelVersion() < 2) {
                        splitter = constants.oldSplitter;
                    }
                    return next(
                        null,
                        dataLocator,
                        destBucketMD,
                        copyObjectSize,
                        sourceVerId,
                        splitter,
                        sourceLocationConstraintName,
                        sourceObjMD,
                    );
                });
            },
            // Get MPU overview object to check authorization to put a part
            // and to get any object location constraint info
            function getMpuOverviewObject(
                dataLocator,
                destBucketMD,
                copyObjectSize,
                sourceVerId,
                splitter,
                sourceLocationConstraintName,
                sourceObjMD,
                next,
            ) {
                const mpuOverviewKey = `overview${splitter}${destObjectKey}${splitter}${uploadId}`;
                return metadata.getObjectMD(mpuBucketName, mpuOverviewKey, null, log, (err, mpuOverviewMD) => {
                    if (err) {
                        // TODO: move to `.is` once BKTCLT-9 is done and bumped in Cloudserver
                        if (err.NoSuchKey) {
                            return next(errors.NoSuchUpload);
                        }
                        log.error('error getting overview object from mpu bucket', {
                            error: err,
                            method: 'objectPutCopyPart::metadata.getObjectMD',
                        });
                        return next(err);
                    }
                    const initiatorID = mpuOverviewMD.initiator.ID;
                    const requesterID = authInfo.isRequesterAnIAMUser() ? authInfo.getArn() : authInfo.getCanonicalID();
                    if (initiatorID !== requesterID) {
                        return next(errors.AccessDenied);
                    }
                    const destObjLocationConstraint = mpuOverviewMD.controllingLocationConstraint;
                    const sseAlgo = mpuOverviewMD['x-amz-server-side-encryption'];
                    const sse = sseAlgo
                        ? {
                              algorithm: sseAlgo,
                              masterKeyId: mpuOverviewMD['x-amz-server-side-encryption-aws-kms-key-id'],
                          }
                        : null;
                    return next(
                        null,
                        dataLocator,
                        destBucketMD,
                        destObjLocationConstraint,
                        copyObjectSize,
                        sourceVerId,
                        sourceLocationConstraintName,
                        sse,
                        splitter,
                        sourceObjMD,
                        mpuOverviewMD,
                    );
                });
            },
            function checkSourceMasterKey(
                dataLocator,
                destBucketMD,
                destObjLocationConstraint,
                copyObjectSize,
                sourceVerId,
                sourceLocationConstraintName,
                sse,
                splitter,
                sourceObjMD,
                mpuOverviewMD,
                next,
            ) {
                const forward = () =>
                    next(
                        null,
                        dataLocator,
                        destBucketMD,
                        destObjLocationConstraint,
                        copyObjectSize,
                        sourceVerId,
                        sourceLocationConstraintName,
                        sse,
                        splitter,
                        sourceObjMD,
                        mpuOverviewMD,
                    );
                // As for a self-copy with CopyObject: the master key in the
                // object metadata may not be the one the data is encrypted with,
                // and CompleteMultipartUpload deletes the original data. Check
                // which key decrypts the whole source locations, then decrypt
                // the copied range with it.
                if (
                    !recordedMasterKeyId ||
                    !overwritesSource(sourceIsDestination, destBucketMD) ||
                    !sourceLocations.some(location => location.cipheredDataKey)
                ) {
                    return forward();
                }
                return setSourceMasterKey(
                    sourceLocations,
                    dataLocator,
                    {
                        objectMasterKeyId: dataLocator[0]?.masterKeyId,
                        recordedMasterKeyId,
                        destMasterKeyId: sse?.masterKeyId,
                    },
                    { bucketName: destBucketName, objectKey: destObjectKey, uploadId },
                    log,
                    err => {
                        if (err) {
                            if (request.sourceServerAccessLog) {
                                // eslint-disable-next-line no-param-reassign
                                request.sourceServerAccessLog.error = err;
                            }
                            return next(err, destBucketMD);
                        }
                        return forward();
                    },
                );
            },
            function goGetData(
                dataLocator,
                destBucketMD,
                destObjLocationConstraint,
                copyObjectSize,
                sourceVerId,
                sourceLocationConstraintName,
                sse,
                splitter,
                sourceObjMD,
                mpuOverviewMD,
                next,
            ) {
                const originalIdentityAuthzResults = request.actionImplicitDenies;
                // eslint-disable-next-line no-param-reassign
                delete request.actionImplicitDenies;

                const algo = mpuOverviewMD.checksumAlgorithm;
                const recompute = algo && _shouldRecomputeChecksum(request, sourceObjMD.checksum, algo);
                // External backends need their own MPU API, so _copyPartStreamingWithChecksum (data.put) can't be used.
                const destIsExternal =
                    constants.externalBackends[config.getLocationConstraintType(destObjLocationConstraint)];
                if (recompute && dataLocator.length > 0 && !destIsExternal) {
                    return _copyPartStreamingWithChecksum(
                        dataLocator,
                        copyObjectSize,
                        sse,
                        destObjLocationConstraint,
                        dataStoreContext,
                        algo,
                        log,
                        (err, result) => {
                            // eslint-disable-next-line no-param-reassign
                            request.actionImplicitDenies = originalIdentityAuthzResults;
                            if (err) {
                                // eslint-disable-next-line no-param-reassign
                                request.sourceServerAccessLog && (request.sourceServerAccessLog.error = err);
                                return next(err, destBucketMD);
                            }
                            return next(
                                null,
                                destBucketMD,
                                result.locations,
                                result.totalHash,
                                copyObjectSize,
                                sourceVerId,
                                sse,
                                new Date().toJSON(),
                                splitter,
                                mpuOverviewMD,
                                result.checksum,
                            );
                        },
                    );
                }

                return data.uploadPartCopy(
                    request,
                    log,
                    destBucketMD,
                    sourceLocationConstraintName,
                    destObjLocationConstraint,
                    dataLocator,
                    dataStoreContext,
                    locationConstraintCheck,
                    sse,
                    (error, eTag, lastModified, serverSideEncryption, locations) => {
                        // eslint-disable-next-line no-param-reassign
                        request.actionImplicitDenies = originalIdentityAuthzResults;
                        const isSkip = error && error.message === 'skip';
                        if (error && !isSkip) {
                            // eslint-disable-next-line no-param-reassign
                            request.sourceServerAccessLog && (request.sourceServerAccessLog.error = error);
                            return next(error, destBucketMD);
                        }

                        // Skip checksum compute for external backends matching UploadPart.
                        if (recompute && !destIsExternal) {
                            return computeChecksumFromDataLocator(dataLocator, algo, log, (cksErr, partChecksum) => {
                                if (cksErr) {
                                    // eslint-disable-next-line no-param-reassign
                                    request.sourceServerAccessLog && (request.sourceServerAccessLog.error = cksErr);
                                    return next(cksErr, destBucketMD);
                                }
                                if (isSkip) {
                                    return next(
                                        skipError,
                                        destBucketMD,
                                        eTag,
                                        lastModified,
                                        sourceVerId,
                                        serverSideEncryption,
                                        undefined,
                                        undefined,
                                        mpuOverviewMD,
                                        partChecksum,
                                    );
                                }
                                return next(
                                    null,
                                    destBucketMD,
                                    locations,
                                    eTag,
                                    copyObjectSize,
                                    sourceVerId,
                                    serverSideEncryption,
                                    lastModified,
                                    splitter,
                                    mpuOverviewMD,
                                    partChecksum,
                                );
                            });
                        }

                        // Reuse the source's stored checksum, or none for a legacy or
                        // external-backend MPU.
                        const partChecksum =
                            algo && !destIsExternal && areChecksumsEnabled()
                                ? { algorithm: algo, value: sourceObjMD.checksum.checksumValue }
                                : undefined;
                        if (isSkip) {
                            return next(
                                skipError,
                                destBucketMD,
                                eTag,
                                lastModified,
                                sourceVerId,
                                serverSideEncryption,
                                undefined,
                                undefined,
                                mpuOverviewMD,
                                partChecksum,
                            );
                        }
                        return next(
                            null,
                            destBucketMD,
                            locations,
                            eTag,
                            copyObjectSize,
                            sourceVerId,
                            serverSideEncryption,
                            lastModified,
                            splitter,
                            mpuOverviewMD,
                            partChecksum,
                        );
                    },
                );
            },
            function getExistingPartInfo(
                destBucketMD,
                locations,
                totalHash,
                copyObjectSize,
                sourceVerId,
                serverSideEncryption,
                lastModified,
                splitter,
                mpuOverviewMD,
                partChecksum,
                next,
            ) {
                const partKey = `${uploadId}${constants.splitter}${paddedPartNumber}`;
                metadata.getObjectMD(mpuBucketName, partKey, {}, log, (err, result) => {
                    // If there is nothing being overwritten just move on
                    // TODO: move to `.is` once BKTCLT-9 is done and bumped in Cloudserver
                    if (err && !err.NoSuchKey) {
                        log.debug('error getting current part (if any)', { error: err });
                        return next(err);
                    }
                    let oldLocations;
                    let prevObjectSize = null;
                    if (result) {
                        oldLocations = result.partLocations;
                        prevObjectSize = result['content-length'];
                        // Pull locations to clean up any potential orphans
                        // in data if object put is an overwrite of
                        // already existing object with same key and part number
                        oldLocations = Array.isArray(oldLocations) ? oldLocations : [oldLocations];
                    }
                    return next(
                        null,
                        destBucketMD,
                        locations,
                        totalHash,
                        prevObjectSize,
                        copyObjectSize,
                        sourceVerId,
                        serverSideEncryption,
                        lastModified,
                        oldLocations,
                        splitter,
                        mpuOverviewMD,
                        partChecksum,
                    );
                });
            },
            function storeNewPartMetadata(
                destBucketMD,
                locations,
                totalHash,
                prevObjectSize,
                copyObjectSize,
                sourceVerId,
                serverSideEncryption,
                lastModified,
                oldLocations,
                splitter,
                mpuOverviewMD,
                partChecksum,
                next,
            ) {
                const metaStoreParams = {
                    partNumber: paddedPartNumber,
                    contentMD5: totalHash,
                    size: copyObjectSize,
                    uploadId,
                    splitter: constants.splitter,
                    lastModified,
                    overheadField: constants.overheadField,
                    ownerId: destBucketMD.getOwner(),
                };
                if (partChecksum) {
                    metaStoreParams.checksumValue = partChecksum.value;
                    metaStoreParams.checksumAlgorithm = partChecksum.algorithm;
                }
                return services.metadataStorePart(mpuBucketName, locations, metaStoreParams, log, err => {
                    if (err) {
                        log.debug('error storing new metadata', { error: err, method: 'storeNewPartMetadata' });
                        return next(err);
                    }
                    return next(
                        null,
                        locations,
                        oldLocations,
                        destBucketMD,
                        totalHash,
                        lastModified,
                        sourceVerId,
                        serverSideEncryption,
                        prevObjectSize,
                        copyObjectSize,
                        splitter,
                        mpuOverviewMD,
                        partChecksum,
                    );
                });
            },
            function checkCanDeleteOldLocations(
                partLocations,
                oldLocations,
                destBucketMD,
                totalHash,
                lastModified,
                sourceVerId,
                serverSideEncryption,
                prevObjectSize,
                copyObjectSize,
                splitter,
                mpuOverviewMD,
                partChecksum,
                next,
            ) {
                if (!oldLocations) {
                    return next(
                        null,
                        oldLocations,
                        destBucketMD,
                        totalHash,
                        lastModified,
                        sourceVerId,
                        serverSideEncryption,
                        prevObjectSize,
                        copyObjectSize,
                        mpuOverviewMD,
                        partChecksum,
                    );
                }
                return services.isCompleteMPUInProgress(
                    {
                        bucketName: destBucketName,
                        objectKey: destObjectKey,
                        uploadId,
                        splitter,
                    },
                    log,
                    (err, completeInProgress) => {
                        if (err) {
                            return next(err, destBucketMD);
                        }
                        let oldLocationsToDelete = oldLocations;
                        // Prevent deletion of old data if a completeMPU
                        // is already in progress because then there is no
                        // guarantee that the old location will not be the
                        // committed one.
                        if (completeInProgress) {
                            log.warn('not deleting old locations because CompleteMPU is in progress', {
                                method: 'objectPutCopyPart::checkCanDeleteOldLocations',
                                bucketName: destBucketName,
                                objectKey: destObjectKey,
                                uploadId,
                                partLocations,
                                oldLocations,
                            });
                            oldLocationsToDelete = null;
                        }
                        return next(
                            null,
                            oldLocationsToDelete,
                            destBucketMD,
                            totalHash,
                            lastModified,
                            sourceVerId,
                            serverSideEncryption,
                            prevObjectSize,
                            copyObjectSize,
                            mpuOverviewMD,
                            partChecksum,
                        );
                    },
                );
            },
            function cleanupExistingData(
                oldLocationsToDelete,
                destBucketMD,
                totalHash,
                lastModified,
                sourceVerId,
                serverSideEncryption,
                prevObjectSize,
                copyObjectSize,
                mpuOverviewMD,
                partChecksum,
                next,
            ) {
                // Clean up the old data now that new metadata (with new
                // data locations) has been stored
                if (oldLocationsToDelete) {
                    return data.batchDelete(oldLocationsToDelete, request.method, null, log, err => {
                        if (err) {
                            // if error, log the error and move on as it is not
                            // relevant to the client as the client's
                            // object already succeeded putting data, metadata
                            log.error('error deleting existing data', { error: err });
                        }
                        return next(
                            null,
                            destBucketMD,
                            totalHash,
                            lastModified,
                            sourceVerId,
                            serverSideEncryption,
                            prevObjectSize,
                            copyObjectSize,
                            mpuOverviewMD,
                            partChecksum,
                        );
                    });
                }
                return next(
                    null,
                    destBucketMD,
                    totalHash,
                    lastModified,
                    sourceVerId,
                    serverSideEncryption,
                    prevObjectSize,
                    copyObjectSize,
                    mpuOverviewMD,
                    partChecksum,
                );
            },
        ],
        (
            err,
            destBucketMD,
            totalHash,
            lastModified,
            sourceVerId,
            serverSideEncryption,
            prevObjectSize,
            copyObjectSize,
            mpuOverviewMD,
            partChecksum,
        ) => {
            const corsHeaders = collectCorsHeaders(request.headers.origin, request.method, destBucketMD);

            // Store full object size for server access logs
            if (request.serverAccessLog) {
                // eslint-disable-next-line no-param-reassign
                request.serverAccessLog.objectSize = copyObjectSize;
            }

            // Initialize the queue for internal log request logging
            initializeInternalLogRequestQueue(request);
            // Queue the source-side access log (REST.COPY.PART_GET)
            queueInternalLogRequest(request, {
                operation: 'REST.COPY.PART_GET',
                sourceBucket,
                sourceObject,
                objectSize: copyObjectSize || null,
            });

            if (err && err !== skipError) {
                log.trace('error from copy part waterfall', { error: err });
                monitoring.promMetrics('PUT', destBucketName, err.code, 'putObjectCopyPart');
                return callback(err, null, corsHeaders);
            }
            const xml = [
                '<?xml version="1.0" encoding="UTF-8"?>',
                '<CopyPartResult>',
                '<LastModified>',
                new Date(lastModified).toISOString(),
                '</LastModified>',
                '<ETag>&quot;',
                totalHash,
                '&quot;</ETag>',
            ];
            // Surface the part checksum only for non-default MPUs like AWS.
            if (partChecksum && !mpuOverviewMD.checksumIsDefault) {
                const xmlTag = algorithms[partChecksum.algorithm] && algorithms[partChecksum.algorithm].xmlTag;
                if (xmlTag) {
                    xml.push(`<${xmlTag}>`, partChecksum.value, `</${xmlTag}>`);
                }
            }
            xml.push('</CopyPartResult>');
            const xmlStr = xml.join('');

            const additionalHeaders = corsHeaders || {};
            if (serverSideEncryption) {
                setSSEHeaders(additionalHeaders, serverSideEncryption.algorithm, serverSideEncryption.masterKeyId);
            }
            additionalHeaders['x-amz-copy-source-version-id'] = sourceVerId;
            pushMetric('uploadPartCopy', log, {
                authInfo,
                canonicalID: destBucketMD.getOwner(),
                bucket: destBucketName,
                keys: [destObjectKey],
                newByteLength: copyObjectSize,
                oldByteLength: prevObjectSize,
                location: destBucketMD.getLocationConstraint(),
            });
            monitoring.promMetrics('PUT', destBucketName, '200', 'putObjectCopyPart');
            return callback(null, xmlStr, additionalHeaders);
        },
    );
}

module.exports = objectPutCopyPart;
// exported for unit tests
module.exports._shouldRecomputeChecksum = _shouldRecomputeChecksum;
module.exports._copyPartStreamingWithChecksum = _copyPartStreamingWithChecksum;
