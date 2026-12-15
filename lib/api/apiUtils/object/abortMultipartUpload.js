const async = require('async');
const { errors, storage, versioning } = require('@scality/arsenal');

const constants = require('../../../../constants');
const { data } = require('../../../data/wrapper');
const locationConstraintCheck = require('../object/locationConstraintCheck');
const metadataUtils = require('../../../metadata/metadataUtils');
const { validateQuotas } = require('../quotas/quotaUtils');
const services = require('../../../services');
const metadata = require('../../../metadata/wrapper');
const { preprocessingVersioningDelete } = require('./versioning');
const { config } = require('../../../Config');

const { getObjectTag } = storage.metadata.objectTag;
const { DbPrefixes } = versioning.VersioningConstants;
// Experiment: Abort deletes the overview and the parts in one conditional batch
// (see commitAbort). On a lost condition it lists again, up to 3 times, then 503.
const MAX_CONDITION_RETRIES = 3;
const CONDITION_RETRY_BASE_DELAY_MS = 10;
// Test hook: widens the window between the parts listing and the batch.
const COMMIT_DELAY_MS = Number(process.env.EXPERIMENT_ABORT_COMMIT_DELAY_MS) || 0;

function abortMultipartUpload(authInfo, bucketName, objectKey, uploadId, log, callback, request) {
    const metadataValMPUparams = {
        authInfo,
        bucketName,
        objectKey,
        uploadId,
        preciseRequestType: request.apiMethods || 'multipartDelete',
        request,
    };

    log.debug('processing request', { method: 'abortMultipartUpload' });
    // For validating the request at the destinationBucket level
    // params are the same as validating at the MPU level
    // but the requestType is the more general 'objectDelete'
    const metadataValParams = Object.assign({}, metadataValMPUparams);
    metadataValParams.requestType = 'objectPut';
    const authzIdentityResult = request ? request.actionImplicitDenies : false;

    async.waterfall(
        [
            function checkDestBucketVal(next) {
                metadataUtils.standardMetadataValidateBucketAndObj(
                    metadataValParams,
                    authzIdentityResult,
                    log,
                    (err, destinationBucket, objectMD) => {
                        if (err) {
                            log.error('error validating request', { error: err });
                            return next(err, destinationBucket);
                        }
                        if (destinationBucket.policies) {
                            // TODO: Check bucket policies to see if user is granted
                            // permission or forbidden permission to take
                            // given action.
                            // If permitted, add 'bucketPolicyGoAhead'
                            // attribute to params for validating at MPU level.
                            // This is GH Issue#76
                            metadataValMPUparams.requestType = 'bucketPolicyGoAhead';
                        }
                        return next(null, destinationBucket, objectMD);
                    },
                );
            },
            function checkMPUval(destBucket, objectMD, next) {
                metadataValParams.log = log;
                services.metadataValidateMultipart(metadataValParams, (err, mpuBucket, mpuOverviewObj, storedMetadata) => {
                    if (err) {
                        log.error('error validating multipart', { error: err });
                        return next(err, destBucket);
                    }
                    return next(err, mpuBucket, mpuOverviewObj, storedMetadata, destBucket, objectMD);
                });
            },
            function abortExternalMpu(mpuBucket, mpuOverviewObj, storedMetadata, destBucket, objectMD, next) {
                const location = mpuOverviewObj.controllingLocationConstraint;
                const originalIdentityAuthzResults = request.actionImplicitDenies;
                // eslint-disable-next-line no-param-reassign
                delete request.actionImplicitDenies;
                return data.abortMPU(
                    objectKey,
                    uploadId,
                    location,
                    bucketName,
                    request,
                    destBucket,
                    locationConstraintCheck,
                    log,
                    (err, skipDataDelete) => {
                        // eslint-disable-next-line no-param-reassign
                        request.actionImplicitDenies = originalIdentityAuthzResults;
                        if (err) {
                            log.error('error aborting MPU', { error: err });
                            return next(err, destBucket);
                        }
                        // for Azure and GCP we do not need to delete data
                        // for all other backends, skipDataDelete will be set to false
                        return next(null, mpuBucket, storedMetadata, destBucket, objectMD, skipDataDelete);
                    },
                );
            },
            // Experiment: list the parts, then delete the overview and every
            // listed part in one batch, conditioned on the overview being the
            // one read and on the parts being exactly the ones listed. A part
            // written in between fails the batch, which lists again; a part
            // written after fails its own condition on the overview. The data
            // is deleted once no metadata references it anymore.
            function commitAbort(mpuBucket, storedMetadata, destBucket, objectMD, skipDataDelete, next) {
                const mpuBucketName = mpuBucket.getName();
                let splitter = constants.splitter;
                // BACKWARD: Remove to remove the old splitter
                if (mpuBucket.getMdBucketModelVersion() < 2) {
                    splitter = constants.oldSplitter;
                }
                const mpuOverviewKey = `overview${splitter}${objectKey}${splitter}${uploadId}`;
                const done = storedParts => next(null, mpuBucket, storedParts, destBucket, objectMD, skipDataDelete);
                const attempt = (overviewMD, retries) =>
                    services.getMPUparts(mpuBucketName, uploadId, log, (err, result) => {
                        if (err) {
                            log.error('error getting parts', { error: err });
                            return next(err, destBucket);
                        }
                        const storedParts = result.Contents;
                        const keys = [mpuOverviewKey, ...storedParts.map(item => item.key)];
                        const overviewTag = getObjectTag(overviewMD);
                        if (overviewTag === undefined) {
                            // backend without value tags: unconditional deletes
                            return services.batchDeleteObjectMetadata(mpuBucketName, keys, log, err =>
                                err ? next(err, destBucket) : done(storedParts),
                            );
                        }
                        const batch = keys.map(key => ({ type: 'del', key: `${DbPrefixes.Master}${key}` }));
                        const conditions = [
                            { matches: mpuOverviewKey, tag: overviewTag },
                            {
                                prefixMatches: uploadId,
                                entries: Object.fromEntries(storedParts.map(item => [item.key, item.tag])),
                            },
                        ];
                        return setTimeout(
                            () =>
                                metadata.execBatch(mpuBucketName, batch, { conditions }, log, err => {
                                    if (err && err.is && err.is.PreconditionFailed) {
                                        return retry(retries);
                                    }
                                    if (err) {
                                        log.error('error deleting the upload metadata', { error: err });
                                        return next(err, destBucket);
                                    }
                                    return done(storedParts);
                                }),
                            COMMIT_DELAY_MS,
                        );
                    });
                const retry = retries => {
                    if (retries >= MAX_CONDITION_RETRIES) {
                        return next(errors.ServiceUnavailable, destBucket);
                    }
                    const delay = (CONDITION_RETRY_BASE_DELAY_MS * 2 ** retries * (1 + Math.random())) / 2;
                    return setTimeout(
                        () =>
                            metadata.getObjectMD(mpuBucketName, mpuOverviewKey, {}, log, (err, overviewMD) => {
                                if (err && err.is && err.is.NoSuchKey) {
                                    return next(errors.NoSuchUpload, destBucket);
                                }
                                if (err) {
                                    return next(err, destBucket);
                                }
                                return attempt(overviewMD, retries + 1);
                            }),
                        delay,
                    );
                };
                return attempt(storedMetadata, 0);
            },
            // During Abort, we dynamically detect if the previous CompleteMPU call
            // created potential object metadata wrongly, e.g. by creating
            // an object version when some of the parts are missing.
            // By passing a null objectMD, we tell the subsequent steps
            // to skip the cleanup.
            // Another approach is possible, but not supported by all backends:
            // to honor the uploadId filter in standardMetadataValidateBucketAndObj
            // ensuring the objMD returned has the right uploadId. But this is not
            // supported by Metadata.
            function findObjectToCleanup(mpuBucket, storedParts, destBucket, objectMD, skipDataDelete, next) {
                if (!objectMD) {
                    return next(null, mpuBucket, storedParts, destBucket, null, skipDataDelete);
                }

                // If objectMD exists and has matching uploadId, use it directly
                // This handles all non-versioned cases, and some versioned cases.
                if (objectMD.uploadId === uploadId) {
                    return next(null, mpuBucket, storedParts, destBucket, objectMD, skipDataDelete);
                }

                // If bucket is not versioned, no need to check versions:
                // as the uploadId is not the same, we skip the cleanup.
                if (!destBucket.isVersioningEnabled()) {
                    return next(null, mpuBucket, storedParts, destBucket, null, skipDataDelete);
                }

                // Otherwise, list all versions to find one with a matching uploadId.
                return services.findObjectVersionByUploadId(
                    bucketName,
                    objectKey,
                    uploadId,
                    log,
                    (err, foundVersion) => {
                        if (err) {
                            log.warn('error finding object version by uploadId, proceeding without cleanup', {
                                error: err,
                                method: 'abortMultipartUpload.findObjectToCleanup',
                            });
                            // On error, continue the abort without an objectMD to clean up.
                            return next(null, mpuBucket, storedParts, destBucket, null, skipDataDelete);
                        }
                        if (!foundVersion) {
                            return next(null, mpuBucket, storedParts, destBucket, null, skipDataDelete);
                        }
                        // foundVersion is not in objectMD format, see MetadataWrapper _parseListEntries
                        // multiple fields are missing or differ in list entry versus objectMD
                        return metadataUtils.metadataGetObject(
                            bucketName,
                            objectKey,
                            foundVersion.VersionId,
                            null,
                            log,
                            (err, objectMD) => {
                                if (err) {
                                    log.warn('error getting object version metadata, proceeding without cleanup', {
                                        error: err,
                                        method: 'abortMultipartUpload.findObjectToCleanup',
                                    });
                                    // On error, continue the abort without an objectMD to clean up.
                                    return next(null, mpuBucket, storedParts, destBucket, null, skipDataDelete);
                                }
                                return next(null, mpuBucket, storedParts, destBucket, objectMD, skipDataDelete);
                            },
                        );
                    },
                );
            },
            function deleteObjectMetadata(mpuBucket, storedParts, destBucket, objectMD, skipDataDelete, next) {
                if (!objectMD) {
                    return next(null, mpuBucket, storedParts, destBucket, objectMD, skipDataDelete);
                }

                log.debug('Object has existing metadata, deleting them', {
                    method: 'abortMultipartUpload',
                    bucketName,
                    objectKey,
                    uploadId,
                    versionId: objectMD.versionId,
                });

                const options = preprocessingVersioningDelete(
                    bucketName,
                    destBucket,
                    objectMD,
                    objectMD.versionId,
                    config.nullVersionCompatMode,
                );
                options.replayId = uploadId;
                options.overheadField = constants.overheadField;
                // This is a ghost metadata, without data loss, so skip oplog
                options.doesNotNeedOpogUpdate = true;

                return metadata.deleteObjectMD(bucketName, objectKey, options, log, err => {
                    if (err) {
                        // Handle concurrent deletion of this object metadata
                        if (err.is?.NoSuchKey) {
                            log.debug('object metadata already deleted or does not exist', {
                                method: 'abortMultipartUpload',
                                bucketName,
                                objectKey,
                                versionId: objectMD.versionId,
                            });
                        } else {
                            log.error('error deleting object metadata', { error: err });
                        }
                    }
                    // Continue with the operation regardless of deletion success/failure
                    // The important part is that we tried to clean up
                    return next(null, mpuBucket, storedParts, destBucket, objectMD, skipDataDelete);
                });
            },
            function deleteData(mpuBucket, storedParts, destBucket, objectMD, skipDataDelete, next) {
                if (skipDataDelete) {
                    return next(null, mpuBucket, storedParts, destBucket);
                }
                // The locations were sent to metadata as an array
                // under partLocations.  Pull the partLocations.
                const locations = storedParts.flatMap(item => item.value.partLocations);
                if (locations.length === 0) {
                    return next(null, mpuBucket, storedParts, destBucket);
                }

                // Add object data locations if they exist
                if (objectMD?.location) {
                    const existingLocations = new Set(locations.map(loc => loc.key));
                    const remainingObjectLocations = objectMD.location.filter(loc => !existingLocations.has(loc.key));
                    locations.push(...remainingObjectLocations);
                }

                return async.eachLimit(
                    locations,
                    5,
                    (loc, cb) => {
                        data.delete(loc, log, err => {
                            if (err) {
                                log.warn('delete ObjectPart failed', { err });
                            }
                            cb();
                        });
                    },
                    () => {
                        const length = storedParts.reduce((length, loc) => length + loc.value.Size, 0);
                        return validateQuotas(
                            request,
                            destBucket,
                            request.accountQuotas,
                            ['objectDelete'],
                            'objectDelete',
                            -length,
                            false,
                            log,
                            err => {
                                if (err) {
                                    // Ignore error, as the data has been deleted already: only inflight count
                                    // has not been updated, and will be eventually consistent anyway
                                    log.warn('failed to update inflights', {
                                        method: 'abortMultipartUpload',
                                        locations,
                                        error: err,
                                    });
                                }
                                next(null, mpuBucket, storedParts, destBucket);
                            },
                        );
                    },
                );
            },
            function sumPartSizes(mpuBucket, storedParts, destBucket, next) {
                // Get the sum of all part sizes to include in pushMetric object
                const partSizeSum = storedParts
                    .map(item => item.value.Size)
                    .reduce((currPart, nextPart) => currPart + nextPart, 0);
                return next(null, destBucket, partSizeSum);
            },
        ],
        callback,
    );
}

module.exports = abortMultipartUpload;
