const async = require('async');
const { errors, versioning, s3middleware, storage } = require('@scality/arsenal');
const checkDateModifiedHeaders = s3middleware.checkDateModifiedHeaders;
const collectCorsHeaders = require('../utilities/collectCorsHeaders');
const services = require('../services');
const { pushMetric } = require('../utapi/utilities');
const createAndStoreObject = require('./apiUtils/object/createAndStoreObject');
const { decodeVersionId, preprocessingVersioningDelete } = require('./apiUtils/object/versioning');
const { standardMetadataValidateBucketAndObj } = require('../metadata/metadataUtils');
const monitoring = require('../utilities/monitoringHandler');
const { hasGovernanceBypassHeader, ObjectLockInfo } = require('./apiUtils/object/objectLockHelpers');
const { config } = require('../Config');
const { _deleteRequiresOplogUpdate } = require('./apiUtils/object/deleteObject');

const versionIdUtils = versioning.VersionID;
const objectLockedError = new Error('object locked');

// Experiment: on a non-versioned bucket the metadata delete is conditioned on the object read
// (a blind delete removes an object written meanwhile, whose data is then orphaned). A lost
// condition restarts the request, up to 3 times, then 503.
const { getObjectTag } = storage.metadata.objectTag;
const MAX_DELETE_RETRIES = 3;
const DELETE_RETRY_BASE_DELAY_MS = 10;
const retryDeleteSignal = new Error('retry delete');
const { overheadField } = require('../../constants');

/**
 * objectDeleteInternal - DELETE an object from a bucket
 * @param {AuthInfo} authInfo - requester's infos
 * @param {object} request - request object given by router,
 *                           includes normalized headers
 * @param {Logger} log - werelogs request instance
 * @param {boolean} isExpiration - true if the call comes from LifecycleExpiration
 * @param {function} cb - final cb to call with the result and response headers
 * @return {undefined}
 */
function objectDeleteInternal(authInfo, request, log, isExpiration, cb) {
    log.debug('processing request', { method: 'objectDeleteInternal' });
    if (authInfo.isRequesterPublicUser()) {
        log.debug('operation not available for public user');
        monitoring.promMetrics('DELETE', request.bucketName, 403, 'deleteObject');
        return cb(errors.AccessDenied);
    }
    const bucketName = request.bucketName;
    const objectKey = request.objectKey;

    const decodedVidResult = decodeVersionId(request.query);
    if (decodedVidResult instanceof Error) {
        log.trace('invalid versionId query', {
            versionId: request.query.versionId,
            error: decodedVidResult,
        });
        return cb(decodedVidResult);
    }
    const reqVersionId = decodedVidResult;
    const hasGovernanceBypass = hasGovernanceBypassHeader(request.headers);

    const valParams = {
        authInfo,
        bucketName,
        objectKey,
        versionId: reqVersionId,
        requestType: request.apiMethods || 'objectDelete',
        request,
    };

    const canonicalID = authInfo.getCanonicalID();
    return async.waterfall(
        [
            function validateBucketAndObj(next) {
                return standardMetadataValidateBucketAndObj(
                    valParams,
                    request.actionImplicitDenies,
                    log,
                    (err, bucketMD, objMD) => {
                        if (err) {
                            return next(err, bucketMD);
                        }

                        const versioningCfg = bucketMD.getVersioningConfiguration();
                        if (!objMD) {
                            if (!versioningCfg) {
                                return next(errors.NoSuchKey, bucketMD);
                            }
                            // AWS does not return an error when trying to delete a
                            // specific version that does not exist. We skip to the end
                            // of the waterfall here.
                            if (reqVersionId) {
                                log.debug('trying to delete specific version that does not exist');
                                return next(errors.NoSuchVersion, bucketMD);
                            }
                            // To adhere to AWS behavior, create a delete marker even
                            // if trying to delete an object that does not exist when
                            // versioning has been configured
                            return next(null, bucketMD, objMD);
                        }

                        if (
                            versioningCfg &&
                            versioningCfg.Status === 'Enabled' &&
                            objMD.versionId === reqVersionId &&
                            isExpiration &&
                            !objMD.isDeleteMarker
                        ) {
                            log.warn(
                                'expiration is trying to delete a master version of an object with versioning enabled',
                                {
                                    method: 'objectDeleteInternal',
                                    isExpiration,
                                    reqVersionId,
                                    versionId: objMD.versionId,
                                    replicationState: objMD.replicationInfo,
                                    location: objMD.location,
                                    originOp: objMD.originOp,
                                },
                            );
                        }
                        if (reqVersionId && objMD.location && Array.isArray(objMD.location) && objMD.location[0]) {
                            // we need this information for data deletes to AWS
                            // eslint-disable-next-line no-param-reassign
                            objMD.location[0].deleteVersion = true;
                        }
                        if (objMD['content-length'] !== undefined) {
                            log.end().addDefaultFields({
                                bytesDeleted: objMD['content-length'],
                            });
                            // Store full object size for server access logs
                            if (request.serverAccessLog) {
                                // eslint-disable-next-line no-param-reassign
                                request.serverAccessLog.analyticsBytesDeleted = objMD['content-length'];
                                // eslint-disable-next-line no-param-reassign
                                request.serverAccessLog.objectSize = parseInt(objMD['content-length'], 10);
                            }
                        }
                        return next(null, bucketMD, objMD);
                    },
                );
            },
            function evaluateObjectLockPolicy(bucketMD, objectMD, next) {
                // AWS only returns an object lock error if a version id
                // is specified, else continue to create a delete marker
                if (!reqVersionId) {
                    return next(null, bucketMD, objectMD);
                }

                const objLockInfo = new ObjectLockInfo({
                    mode: objectMD.retentionMode,
                    date: objectMD.retentionDate,
                    legalHold: objectMD.legalHold || false,
                });

                // If the object can not be deleted raise an error
                if (!objLockInfo.canModifyObject(hasGovernanceBypass)) {
                    log.debug('trying to delete locked object');
                    return next(objectLockedError, bucketMD);
                }

                return next(null, bucketMD, objectMD);
            },
            function validateHeaders(bucketMD, objectMD, next) {
                if (objectMD) {
                    const lastModified = objectMD['last-modified'];
                    const { modifiedSinceRes, unmodifiedSinceRes } = checkDateModifiedHeaders(
                        request.headers,
                        lastModified,
                    );
                    const err = modifiedSinceRes.error || unmodifiedSinceRes.error;
                    if (err) {
                        return process.nextTick(() => next(err, bucketMD));
                    }
                }
                return process.nextTick(() => next(null, bucketMD, objectMD));
            },
            function deleteOperation(bucketMD, objectMD, next) {
                const delOptions = preprocessingVersioningDelete(
                    bucketName,
                    bucketMD,
                    objectMD,
                    reqVersionId,
                    config.nullVersionCompatMode,
                );
                const deleteInfo = {
                    removeDeleteMarker: false,
                    newDeleteMarker: false,
                };
                if (delOptions && delOptions.deleteData && bucketMD.isNFS() && bucketMD.getReplicationConfiguration()) {
                    // If an NFS bucket that has replication configured, we want
                    // to put a delete marker on the destination even though the
                    // source does not have versioning.
                    return createAndStoreObject(
                        bucketName,
                        bucketMD,
                        objectKey,
                        objectMD,
                        authInfo,
                        canonicalID,
                        null,
                        request,
                        true,
                        null,
                        log,
                        isExpiration
                            ? 's3:LifecycleExpiration:DeleteMarkerCreated'
                            : 's3:ObjectRemoved:DeleteMarkerCreated',
                        err => {
                            if (err) {
                                return next(err);
                            }
                            if (objectMD.isDeleteMarker) {
                                // record that we deleted a delete marker to set
                                // response headers accordingly
                                deleteInfo.removeDeleteMarker = true;
                            }
                            return services.deleteObject(
                                bucketName,
                                objectMD,
                                objectKey,
                                delOptions,
                                false,
                                log,
                                isExpiration ? 's3:LifecycleExpiration:Delete' : 's3:ObjectRemoved:Delete',
                                (err, delResult) => next(err, bucketMD, objectMD, delResult, deleteInfo),
                            );
                        },
                    );
                }
                if (delOptions && delOptions.deleteData) {
                    delOptions.overheadField = overheadField;
                    if (objectMD.isDeleteMarker) {
                        // record that we deleted a delete marker to set
                        // response headers accordingly
                        deleteInfo.removeDeleteMarker = true;
                    }

                    if (objectMD.uploadId) {
                        delOptions.replayId = objectMD.uploadId;
                    }

                    if (!_deleteRequiresOplogUpdate(objectMD, bucketMD)) {
                        delOptions.doesNotNeedOpogUpdate = true;
                    }

                    const conditional = !bucketMD.getVersioningConfiguration() && getObjectTag(objectMD) !== undefined;
                    if (conditional) {
                        delOptions.conditions = [{ matches: objectKey, tag: getObjectTag(objectMD) }];
                    }

                    return services.deleteObject(
                        bucketName,
                        objectMD,
                        objectKey,
                        delOptions,
                        false,
                        log,
                        isExpiration ? 's3:LifecycleExpiration:Delete' : 's3:ObjectRemoved:Delete',
                        (err, delResult) => {
                            if (conditional && err && err.is && err.is.PreconditionFailed) {
                                return next(retryDeleteSignal, bucketMD);
                            }
                            return next(err, bucketMD, objectMD, delResult, deleteInfo);
                        },
                    );
                }
                // putting a new delete marker
                deleteInfo.newDeleteMarker = true;
                return createAndStoreObject(
                    bucketName,
                    bucketMD,
                    objectKey,
                    objectMD,
                    authInfo,
                    canonicalID,
                    null,
                    request,
                    deleteInfo.newDeleteMarker,
                    null,
                    overheadField,
                    log,
                    isExpiration
                        ? 's3:LifecycleExpiration:DeleteMarkerCreated'
                        : 's3:ObjectRemoved:DeleteMarkerCreated',
                    (err, newDelMarkerRes) => {
                        next(err, bucketMD, objectMD, newDelMarkerRes, deleteInfo);
                    },
                );
            },
        ],
        (err, bucketMD, objectMD, result, deleteInfo) => {
            if (err === retryDeleteSignal) {
                // the object changed between our read and our delete: start over
                const retries = request._deleteRetries || 0;
                if (retries >= MAX_DELETE_RETRIES) {
                    return cb(errors.ServiceUnavailable, collectCorsHeaders(request.headers.origin, request.method,
                        bucketMD));
                }
                request._deleteRetries = retries + 1; // eslint-disable-line no-param-reassign
                const delay = (DELETE_RETRY_BASE_DELAY_MS * 2 ** retries * (1 + Math.random())) / 2;
                return setTimeout(() => objectDeleteInternal(authInfo, request, log, isExpiration, cb), delay);
            }
            const resHeaders = collectCorsHeaders(request.headers.origin, request.method, bucketMD);
            // if deleting a specific version or delete marker, return version id
            // in the response headers, even in case of NoSuchVersion
            if (reqVersionId) {
                resHeaders['x-amz-version-id'] =
                    reqVersionId === 'null' ? reqVersionId : versionIdUtils.encode(reqVersionId);
                if (deleteInfo && deleteInfo.removeDeleteMarker) {
                    resHeaders['x-amz-delete-marker'] = true;
                }
            }
            if (err === objectLockedError) {
                log.debug('preventing deletion due to object lock', {
                    error: errors.AccessDenied,
                    objectLocked: true,
                    method: 'objectDelete',
                });
                return cb(errors.AccessDenied, resHeaders);
            }
            if (err) {
                log.debug('error processing request', { error: err, method: 'objectDelete' });
                monitoring.promMetrics('DELETE', bucketName, err.code, 'deleteObject');
                return cb(err, resHeaders);
            }
            if (deleteInfo.newDeleteMarker) {
                // if we created a new delete marker, return true for
                // x-amz-delete-marker and the version ID of the new delete marker
                if (result.versionId) {
                    resHeaders['x-amz-delete-marker'] = true;
                    resHeaders['x-amz-version-id'] =
                        result.versionId === 'null' ? result.versionId : versionIdUtils.encode(result.versionId);
                }

                /* byteLength is passed under the following conditions:
                 * - bucket versioning is suspended
                 * - object version id is null
                 * and one of:
                 * - the content length of the object exists
                 *        - or -
                 * - it is a delete marker
                 * In this case, the master key is deleted and replaced with a delete marker.
                 * The decrement accounts for the deletion of the master key when utapi reports
                 * on the number of objects.
                 */
                // FIXME: byteLength may be incorrect, see S3C-7440
                const versioningSuspended =
                    bucketMD.getVersioningConfiguration() &&
                    bucketMD.getVersioningConfiguration().Status === 'Suspended';
                const deletedSuspendedMasterVersion = versioningSuspended && !!objectMD;
                // Default to 0 content-length to cover deleting a DeleteMarker
                const objectByteLength = (objectMD && objectMD['content-length']) || 0;
                const byteLength = deletedSuspendedMasterVersion ? Number.parseInt(objectByteLength, 10) : null;

                pushMetric('putDeleteMarkerObject', log, {
                    authInfo,
                    byteLength,
                    bucket: bucketName,
                    keys: [objectKey],
                    versionId: result.versionId,
                    location: objectMD ? objectMD.dataStoreName : undefined,
                });
            } else {
                log.end().addDefaultFields({
                    contentLength: objectMD['content-length'],
                });
                pushMetric('deleteObject', log, {
                    authInfo,
                    canonicalID: bucketMD.getOwner(),
                    bucket: bucketName,
                    keys: [objectKey],
                    byteLength: Number.parseInt(objectMD['content-length'], 10),
                    numberOfObjects: 1,
                    location: objectMD.dataStoreName,
                    isDelete: true,
                });
                monitoring.promMetrics(
                    'DELETE',
                    bucketName,
                    '200',
                    'deleteObject',
                    Number.parseInt(objectMD['content-length'], 10),
                );
            }
            return cb(err, resHeaders);
        },
    );
}

/**
 * This function is used to delete an object from a bucket. The bucket must
 * already exist and the user must have permission to delete the object.
 * @param {AuthInfo} authInfo - Instance of AuthInfo class with requester's info
 * @param {object} request - http request object
 * @param {werelogs.Logger} log - Logger object
 * @param {function} cb - callback to server
 * @return {undefined}
 */
function objectDelete(authInfo, request, log, cb) {
    log.debug('processing request', { method: 'objectDelete' });
    return objectDeleteInternal(authInfo, request, log, false, cb);
}

module.exports = {
    objectDelete,
    objectDeleteInternal,
};
