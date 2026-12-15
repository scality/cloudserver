const async = require('async');
const { parseString } = require('xml2js');
const { errors, errorInstances, versioning, s3middleware, storage } = require('@scality/arsenal');

const convertToXml = s3middleware.convertToXml;
const { pushMetric } = require('../utapi/utilities');
const getReplicationInfo = require('./apiUtils/object/getReplicationInfo');

const { data } = require('../data/wrapper');
const collectCorsHeaders = require('../utilities/collectCorsHeaders');
const constants = require('../../constants');
const { config } = require('../Config');
const {
    versioningPreprocessing,
    checkQueryVersionId,
    decodeVID,
    overwritingVersioning,
} = require('./apiUtils/object/versioning');
const services = require('../services');
const { standardMetadataValidateBucketAndObj } = require('../metadata/metadataUtils');
const locationConstraintCheck = require('./apiUtils/object/locationConstraintCheck');
const { skipMpuPartProcessing } = storage.data.external.backendUtils;
const { validateAndFilterMpuParts, generateMpuPartStorageInfo } = s3middleware.processMpuParts;
const locationKeysHaveChanged = require('./apiUtils/object/locationKeysHaveChanged');
const { setExpirationHeaders } = require('./apiUtils/object/expirationHeaders');
const { validatePutVersionId } = require('./apiUtils/object/coldStorage');
const { isColdStorageClass } = require('./apiUtils/object/storageClass');
const { validateQuotas } = require('./apiUtils/quotas/quotaUtils');
const metadata = require('../metadata/wrapper');
const mpuNamespace = require('../metadata/mpuNamespace');
const { setSSEHeaders } = require('./apiUtils/object/sseHeaders');
const {
    algorithms: checksumAlgorithms,
    arsenalErrorFromChecksumError,
    computeCompositeMPUChecksum,
    computeFullObjectMPUChecksum,
    validateCompleteMultipartUploadChecksum,
    validateCompleteMPUChecksumType,
    areChecksumsEnabled,
} = require('./apiUtils/integrity/validateChecksums');

const versionIdUtils = versioning.VersionID;

let splitter = constants.splitter;

const { getObjectTag } = storage.metadata.objectTag;
// Experiment: on a non-versioned bucket, Complete commits in one batch (see storeAsNewObj).
// A lost condition with the upload still open restarts Complete, up to 3 times, then 503.
const MAX_COMMIT_RETRIES = 3;
const COMMIT_RETRY_BASE_DELAY_MS = 10;
const retryCompleteSignal = new Error('retry complete');
const REPLICATION_ACTION = 'MPU';

const allChecksumXmlTags = Object.values(checksumAlgorithms).map(algo => algo.xmlTag);

/**
 * Validate per-part checksums in a CompleteMultipartUpload request body
 * against the stored MPU configuration and stored part metadata.
 *
 * Rules (per AWS):
 * - If a Part element includes a Checksum<Algo> field that does not match the
 *   MPU's configured checksumAlgorithm, return BadDigest.
 * - If a Part element includes the matching Checksum<Algo> field but the value
 *   does not match the stored part's ChecksumValue, return InvalidPart.
 * - If checksumType === 'COMPOSITE' and checksumIsDefault is false, every part
 *   in the request body MUST include the matching Checksum<Algo> field;
 *   missing → InvalidRequest.
 *
 * Parts with no stored ChecksumValue are exempt from both rules: they are
 * uploaded by instances running with checksums disabled. Failing here would make
 * such an MPU permanently uncompletable.
 *
 * @param {object} jsonList - parsed CompleteMultipartUpload XML
 * @param {array} storedParts - parts as returned by services.getMPUparts
 * @param {string} mpuSplitter - splitter used in part keys
 * @param {object} mpuChecksum - { algorithm, type, isDefault }
 * @returns {Error|null}
 */
function validatePerPartChecksums(jsonList, storedParts, mpuSplitter, mpuChecksum) {
    const mpuAlgo = mpuChecksum.algorithm;
    if (!mpuAlgo) {
        // Legacy / pre-checksums MPU, or external-backend MPU,
        // no algorithm tracked, nothing to validate.
        return null;
    }
    const expectedTag = checksumAlgorithms[mpuAlgo] ? checksumAlgorithms[mpuAlgo].xmlTag : null;
    // Skip enforcement if the MPU's algorithm is unknown (shouldn't happen).
    const requireForEachPart = mpuChecksum.type === 'COMPOSITE' && !mpuChecksum.isDefault && expectedTag !== null;

    const storedByPartNumber = new Map();
    storedParts.forEach(item => {
        const partNumber = Number.parseInt(item.key.split(mpuSplitter)[1], 10);
        storedByPartNumber.set(partNumber, item);
    });

    for (const part of jsonList.Part || []) {
        const partNumber = Number.parseInt(part.PartNumber[0], 10);

        const presentTags = allChecksumXmlTags.filter(tag => part[tag]);

        // AWS rejects any per-part Checksum<X> field on a default MPU
        // (one created without an explicit ChecksumAlgorithm) with
        // InvalidPart — even when the value is correct and even when the
        // field matches the implicit default algorithm.
        if (mpuChecksum.isDefault && presentTags.length > 0) {
            return errorInstances.InvalidPart.customizeDescription(
                'One or more of the specified parts could not be found.  ' +
                    'The part may not have been uploaded, or the specified ' +
                    "entity tag may not match the part's entity tag.",
            );
        }

        for (const tag of presentTags) {
            if (tag !== expectedTag) {
                const algoLabel = tag.replace(/^Checksum/, '').toLowerCase();
                return errorInstances.BadDigest.customizeDescription(
                    `The ${algoLabel} you specified for part ${partNumber} did not match what we received.`,
                );
            }
        }

        const storedPart = storedByPartNumber.get(partNumber);
        const storedValue = storedPart && storedPart.value && storedPart.value.ChecksumValue;

        if (expectedTag && presentTags.includes(expectedTag)) {
            const providedValue = part[expectedTag][0];
            // If storedValue is false skip the check. The part was uploaded by a cloudserver with checksums disabled.
            if (storedValue && providedValue !== storedValue) {
                return errorInstances.InvalidPart.customizeDescription(
                    'One or more of the specified parts could not be found.  ' +
                        'The part may not have been uploaded, or the specified ' +
                        "entity tag may not match the part's entity tag.",
                );
            }
        } else if (requireForEachPart && storedValue) {
            return errorInstances.InvalidRequest.customizeDescription(
                `The upload was created using a ${mpuAlgo} checksum. ` +
                    'The complete request must include the checksum for each ' +
                    `part. It was missing for part ${partNumber} in the request.`,
            );
        }
    }
    return null;
}

/**
 * Compute the final-object checksum for a CompleteMultipartUpload from the
 * stored MPU configuration and per-part checksums.
 *
 * Returns `{ result, error, missingPartChecksums }`:
 *   - Success: `{ result: { algorithm, type, value }, error: null }`
 *   - No MPU checksum configured: `{ result: null, error: null }`
 *   - One or more parts carry no stored ChecksumValue: `{ result: null,
 *     error: null, missingPartChecksums: true }`. Those parts were uploaded by
 *     an instance running with checksums disabled, so the object completes
 *     without a checksum rather than stranding the upload. The flag lets the
 *     caller skip validating a client-asserted final checksum, which it has
 *     nothing to compare against.
 *   - "Should-not-happen" branch (unknown checksumType, compute primitive
 *     error): behavior depends on whether the client opted in to checksums —
 *       - Default MPU (`checksumIsDefault === true`): the client never
 *         asked for a checksum; soft-fail with `{ result: null, error: null }`
 *         so the response simply omits the checksum field.
 *       - Explicit MPU (`checksumIsDefault === false`): the client asked
 *         for a checksum at CreateMPU; silently dropping it would violate
 *         the contract. Return `{ result: null, error: <InternalError> }`
 *         for the caller to fail the CompleteMPU.
 *
 * @param {array} storedParts - parts from services.getMPUparts (carry ChecksumValue)
 * @param {array} filteredPartList - validated, ordered subset matching jsonList
 * @param {object} storedMetadata - MPU overview metadata
 * @param {string} mpuSplitter - splitter used in part keys
 * @param {string} uploadId - for log context
 * @param {object} log - werelogs logger
 * @returns {Promise<{ result: ({algorithm, type, value}|null), error: (ArsenalError|null),
 *   missingPartChecksums: (boolean|undefined) }>}
 */
async function computeFinalChecksum(storedParts, filteredPartList, storedMetadata, mpuSplitter, uploadId, log) {
    const algorithm = storedMetadata.checksumAlgorithm;
    const type = storedMetadata.checksumType;
    if (!algorithm || !type) {
        return { result: null, error: null };
    }
    const isDefault = !!storedMetadata.checksumIsDefault;

    function failOrSkip(message, extra) {
        log.error(message, { uploadId, algorithm, type, ...extra });
        if (isDefault) {
            return { result: null, error: null };
        }
        return { result: null, error: errorInstances.InternalError.customizeDescription(message) };
    }

    const storedByKey = new Map();
    storedParts.forEach(p => storedByKey.set(p.key, p));

    const partInputs = [];
    const missingPartNumbers = [];
    for (const fp of filteredPartList) {
        const stored = storedByKey.get(fp.key);
        const value = stored && stored.value && stored.value.ChecksumValue;
        if (!value) {
            missingPartNumbers.push(fp.key.split(mpuSplitter)[1]);
            continue;
        }
        partInputs.push({ value, length: Number.parseInt(fp.size, 10) });
    }

    if (missingPartNumbers.length > 0) {
        log.error(
            'unable to calculate final object checksum, some parts have no stored checksum. ' +
                'Object will be created with no checksum',
            { uploadId, algorithm, type, missingPartNumbers },
        );
        return { result: null, error: null, missingPartChecksums: true };
    }

    let computed;
    if (type === 'COMPOSITE') {
        computed = await computeCompositeMPUChecksum(
            algorithm,
            partInputs.map(p => p.value),
        );
    } else if (type === 'FULL_OBJECT') {
        computed = computeFullObjectMPUChecksum(algorithm, partInputs);
    } else {
        return failOrSkip('unknown MPU checksumType', { checksumType: type });
    }

    if (computed.error) {
        return failOrSkip('final-object checksum computation failed', {
            checksumErrorCode: computed.error.code,
            checksumErrorDetails: computed.error.details,
        });
    }

    return { result: { algorithm, type, value: computed.checksum }, error: null };
}

/*
   Format of xml request:
   <CompleteMultipartUpload>
     <Part>
       <PartNumber>1</PartNumber>
       <ETag>"a54357aff0632cce46d942af68356b38"</ETag>
     </Part>
     <Part>
       <PartNumber>2</PartNumber>
       <ETag>"0c78aef83f66abc1fa1e8477f296d394"</ETag>
     </Part>
     <Part>
       <PartNumber>3</PartNumber>
       <ETag>"acbd18db4cc2f85cedef654fccc4a4d8"</ETag>
     </Part>
   </CompleteMultipartUpload>
   */

/*
  Format of xml response:
      <?xml version='1.0' encoding='UTF-8'?>
    <CompleteMultipartUploadResult
    xmlns='http://s3.amazonaws.com/doc/2006-03-01/'>
      <Location>http://Example-Bucket.s3.amazonaws.com/Example-Object</Location>
      <Bucket>Example-Bucket</Bucket>
      <Key>Example-Object</Key>
      <ETag>"3858f62230ac3c915f300c664312c11f-9"</ETag>
    </CompleteMultipartUploadResult>
   */

/**
 * completeMultipartUpload - Complete a multipart upload
 * @param {AuthInfo} authInfo - Instance of AuthInfo class with requester's info
 * @param {object} request - http request object
 * @param {object} log - Werelogs logger
 * @param {function} callback - callback to server
 * @return {undefined}
 */
function completeMultipartUpload(authInfo, request, log, callback) {
    log.debug('processing request', { method: 'completeMultipartUpload' });
    const bucketName = request.bucketName;
    const objectKey = request.objectKey;
    const hostname = request.parsedHost;
    const uploadId = request.query.uploadId;
    const metadataValParams = {
        authInfo,
        bucketName,
        objectKey,
        uploadId,
        // Note: permissions for completing a multipart upload are the
        // same as putting a part.
        requestType: request.apiMethods || 'putPart or complete',
        log,
        request,
    };
    const xmlParams = {
        bucketName,
        objectKey,
        hostname,
    };
    let oldByteLength = null;
    let finalChecksum = null;
    const responseHeaders = {};
    // Experiment: one-batch commit state (see storeAsNewObj)
    let atomicCommit = false;
    let overviewMD = null;
    let listedParts = null;

    let versionId;
    const putVersionId = request.headers['x-scal-s3-version-id'];
    const isPutVersion = putVersionId || putVersionId === '';
    if (putVersionId) {
        const decodedVidResult = decodeVID(putVersionId);
        if (decodedVidResult instanceof Error) {
            log.trace('invalid x-scal-s3-version-id header', {
                versionId: putVersionId,
                error: decodedVidResult,
            });
            return process.nextTick(() => callback(decodedVidResult));
        }
        versionId = decodedVidResult;
    }

    const queryContainsVersionId = checkQueryVersionId(request.query);
    if (queryContainsVersionId instanceof Error) {
        return callback(queryContainsVersionId);
    }

    function parseXml(xmlToParse, next) {
        return parseString(xmlToParse, (err, result) => {
            if (err || !result || !result.CompleteMultipartUpload || !result.CompleteMultipartUpload.Part) {
                return next(errors.MalformedXML);
            }
            const jsonList = result.CompleteMultipartUpload;
            return next(null, jsonList);
        });
    }

    // Experiment: the commit batch lost a condition. If the upload is still open (the
    // object key or the parts changed), start over. If it is gone, another Complete or an
    // Abort won: succeed if the stored object is this upload's with the same ETag (the
    // same Complete, retried or concurrent), else NoSuchUpload.
    function resolveLostCommit(mpuBucket, keysToDelete, aggregateETag, destinationBucket, next) {
        const mpuOverviewKey = `overview${splitter}${objectKey}${splitter}${uploadId}`;
        return metadata.getObjectMD(mpuBucket.getName(), mpuOverviewKey, {}, log, err => {
            if (!err) {
                return next(retryCompleteSignal);
            }
            if (!err.is || !err.is.NoSuchKey) {
                return next(err, destinationBucket);
            }
            return metadata.getObjectMD(bucketName, objectKey, {}, log, (err, obj) => {
                if (err && (!err.is || !err.is.NoSuchKey)) {
                    return next(err, destinationBucket);
                }
                if (obj && obj.uploadId === uploadId && obj['content-md5'] === aggregateETag) {
                    log.debug('upload completed by a concurrent identical Complete', { uploadId });
                    // nothing left to delete: the winner deleted the keys and the data
                    return next(null, mpuBucket, keysToDelete, aggregateETag, null, destinationBucket,
                        undefined, 0);
                }
                return next(errors.NoSuchUpload, destinationBucket);
            });
        });
    }

    return async.waterfall(
        [
            function validateDestBucket(next) {
                const metadataValParams = {
                    objectKey,
                    authInfo,
                    bucketName,
                    // Required permissions for this action
                    // at the destinationBucket level are same as objectPut
                    requestType: request.apiMethods || 'completeMultipartUpload',
                    versionId,
                    request,
                };
                standardMetadataValidateBucketAndObj(metadataValParams, request.actionImplicitDenies, log, next);
            },
            function validateMultipart(destBucket, objMD, next) {
                if (objMD) {
                    oldByteLength = objMD['content-length'];
                }

                if (isPutVersion) {
                    const error = validatePutVersionId(objMD, putVersionId, log);
                    if (error) {
                        return next(error, destBucket);
                    }
                }

                return services.metadataValidateMultipart(
                    metadataValParams,
                    (err, mpuBucket, mpuOverview, storedMetadata) => {
                        if (err) {
                            log.error('error validating request', { error: err });
                            return next(err, destBucket);
                        }
                        // External-backend MPUs record no checksum config (CLDSRV-964),
                        // so an absent stored type means "not tracked" rather than legacy.
                        // MPUs created while checksums were disabled record none either,
                        // so the header is ignored rather than validated.
                        if (areChecksumsEnabled()) {
                            const mpuLocation = storedMetadata.controllingLocationConstraint;
                            const isExternalMpu =
                                !!constants.externalBackends[config.getLocationConstraintType(mpuLocation)];
                            const typeErr = validateCompleteMPUChecksumType(
                                request.headers,
                                storedMetadata.checksumType,
                                isExternalMpu,
                            );
                            if (typeErr) {
                                return next(arsenalErrorFromChecksumError(typeErr), destBucket);
                            }
                        }
                        // Experiment: one batch writes the object and deletes the upload's
                        // keys, all under conditions. Needs value tags, a non-versioned
                        // bucket (a raw batch cannot create versions) and no external backend.
                        const mpuLocation = storedMetadata.controllingLocationConstraint;
                        atomicCommit =
                            !isPutVersion &&
                            !destBucket.getVersioningConfiguration() &&
                            getObjectTag(storedMetadata) !== undefined &&
                            (!objMD || getObjectTag(objMD) !== undefined) &&
                            !constants.externalBackends[config.getLocationConstraintType(mpuLocation)];
                        overviewMD = storedMetadata;
                        return next(null, destBucket, objMD, mpuBucket, storedMetadata);
                    },
                );
            },
            function parsePartsList(destBucket, objMD, mpuBucket, storedMetadata, next) {
                const location = storedMetadata.controllingLocationConstraint;
                // BACKWARD: Remove to remove the old splitter
                if (mpuBucket.getMdBucketModelVersion() < 2) {
                    splitter = constants.oldSplitter;
                }
                // Reconstruct mpuOverviewKey to point to metadata
                // originally stored when mpu initiated
                const mpuOverviewKey = `overview${splitter}${objectKey}${splitter}${uploadId}`;
                if (request.post) {
                    return parseXml(request.post, (err, jsonList) => {
                        if (err) {
                            log.error('error parsing XML', { error: err });
                            return next(err, destBucket);
                        }
                        return next(
                            null,
                            destBucket,
                            objMD,
                            mpuBucket,
                            jsonList,
                            storedMetadata,
                            location,
                            mpuOverviewKey,
                        );
                    });
                }
                return next(errors.MalformedXML, destBucket);
            },
            function markOverviewForCompletion(
                destBucket,
                objMD,
                mpuBucket,
                jsonList,
                storedMetadata,
                location,
                mpuOverviewKey,
                next,
            ) {
                if (atomicCommit) {
                    // the batch is the commit point: no in-progress mark
                    return next(null, destBucket, objMD, mpuBucket, jsonList, storedMetadata, location, mpuOverviewKey);
                }
                return services.metadataMarkMPObjectForCompletion(
                    {
                        bucketName: mpuBucket.getName(),
                        objectKey,
                        uploadId,
                        splitter,
                        storedMetadata,
                    },
                    log,
                    err => {
                        if (err) {
                            log.error('error marking MPU object for completion', {
                                bucketName: mpuBucket.getName(),
                                objectKey,
                                uploadId,
                                error: err,
                            });
                            return next(err);
                        }
                        return next(
                            null,
                            destBucket,
                            objMD,
                            mpuBucket,
                            jsonList,
                            storedMetadata,
                            location,
                            mpuOverviewKey,
                        );
                    },
                );
            },
            function retrieveParts(
                destBucket,
                objMD,
                mpuBucket,
                jsonList,
                storedMetadata,
                location,
                mpuOverviewKey,
                next,
            ) {
                return services.getMPUparts(mpuBucket.getName(), uploadId, log, (err, result) => {
                    if (err) {
                        log.error('error getting parts', { error: err });
                        return next(err, destBucket);
                    }
                    const storedParts = result.Contents;
                    listedParts = storedParts;
                    const totalMPUSize = storedParts.reduce((acc, part) => acc + part.value.Size, 0);
                    const mpuChecksum = {
                        algorithm: storedMetadata.checksumAlgorithm,
                        type: storedMetadata.checksumType,
                        isDefault: storedMetadata.checksumIsDefault,
                    };
                    let checksumErr = null;
                    if (areChecksumsEnabled()) {
                        checksumErr = validatePerPartChecksums(jsonList, storedParts, splitter, mpuChecksum);
                    }
                    if (checksumErr) {
                        log.debug('per-part checksum validation failed', {
                            error: checksumErr,
                        });
                        return next(checksumErr, destBucket);
                    }
                    return next(
                        null,
                        destBucket,
                        objMD,
                        mpuBucket,
                        storedParts,
                        jsonList,
                        storedMetadata,
                        location,
                        mpuOverviewKey,
                        totalMPUSize,
                    );
                });
            },
            function completeExternalMpu(
                destBucket,
                objMD,
                mpuBucket,
                storedParts,
                jsonList,
                storedMetadata,
                location,
                mpuOverviewKey,
                totalMPUSize,
                next,
            ) {
                const mdInfo = { storedParts, mpuOverviewKey, splitter };
                const mpuInfo = { objectKey, uploadId, jsonList, bucketName, destBucket };
                const originalIdentityImpDenies = request.actionImplicitDenies;
                // eslint-disable-next-line no-param-reassign
                delete request.actionImplicitDenies;
                return data.completeMPU(
                    request,
                    mpuInfo,
                    mdInfo,
                    location,
                    null,
                    null,
                    null,
                    locationConstraintCheck,
                    log,
                    (err, completeObjData) => {
                        // eslint-disable-next-line no-param-reassign
                        request.actionImplicitDenies = originalIdentityImpDenies;
                        if (err) {
                            log.error('error completing MPU externally', { error: err });
                            return next(err, destBucket);
                        }
                        // if mpu not handled externally, completeObjData will be null
                        return next(
                            null,
                            destBucket,
                            objMD,
                            mpuBucket,
                            storedParts,
                            jsonList,
                            storedMetadata,
                            completeObjData,
                            mpuOverviewKey,
                            totalMPUSize,
                        );
                    },
                );
            },
            function validateAndFilterParts(
                destBucket,
                objMD,
                mpuBucket,
                storedParts,
                jsonList,
                storedMetadata,
                completeObjData,
                mpuOverviewKey,
                totalMPUSize,
                next,
            ) {
                if (completeObjData) {
                    return next(
                        null,
                        destBucket,
                        objMD,
                        mpuBucket,
                        storedParts,
                        jsonList,
                        storedMetadata,
                        completeObjData,
                        mpuOverviewKey,
                        completeObjData.filteredPartsObj,
                        totalMPUSize,
                    );
                }
                const filteredPartsObj = validateAndFilterMpuParts(
                    storedParts,
                    jsonList,
                    mpuOverviewKey,
                    splitter,
                    log,
                );
                if (filteredPartsObj.error) {
                    return next(filteredPartsObj.error, destBucket);
                }
                return next(
                    null,
                    destBucket,
                    objMD,
                    mpuBucket,
                    storedParts,
                    jsonList,
                    storedMetadata,
                    completeObjData,
                    mpuOverviewKey,
                    filteredPartsObj,
                    totalMPUSize,
                );
            },
            function processParts(
                destBucket,
                objMD,
                mpuBucket,
                storedParts,
                jsonList,
                storedMetadata,
                completeObjData,
                mpuOverviewKey,
                filteredPartsObj,
                totalMPUSize,
                next,
            ) {
                // Skip the final-checksum compute and its header validation:
                // - if no filteredPartsObj then there is no per-part info to compute from (aws_s3/gcp/ingestion
                //   return no filteredPartsObj; azure returns filteredPartsObj, but its parts store no checksum)
                // - if completeObjData is present it means the MPU was completed by an external backend
                // - if checksums are disabled the parts carry no digest to compose from
                if (!filteredPartsObj || completeObjData || !areChecksumsEnabled()) {
                    return continueProcessParts(null);
                }
                computeFinalChecksum(
                    storedParts,
                    filteredPartsObj.partList,
                    storedMetadata,
                    splitter,
                    uploadId,
                    log,
                ).then(
                    ({ result, error, missingPartChecksums }) => {
                        if (error) {
                            log.error('failing CompleteMPU due to final-object checksum error', {
                                uploadId,
                                error,
                            });
                            return next(error, destBucket);
                        }
                        try {
                            finalChecksum = result;
                            const checksumErr = validateCompleteMultipartUploadChecksum(
                                request.headers,
                                finalChecksum,
                                missingPartChecksums,
                            );
                            if (checksumErr) {
                                log.debug('x-amz-checksum-<algo> header validation failed on CompleteMPU', {
                                    uploadId,
                                    error: checksumErr.error,
                                    details: checksumErr.details,
                                });
                                return next(arsenalErrorFromChecksumError(checksumErr), destBucket);
                            }
                            return continueProcessParts(null);
                        } catch (resolveErr) {
                            log.error('unexpected throw after final-checksum compute', {
                                uploadId,
                                error: resolveErr,
                            });
                            return next(resolveErr, destBucket);
                        }
                    },
                    computeErr => {
                        log.error('final-object checksum compute threw', {
                            uploadId,
                            error: computeErr,
                        });
                        return next(computeErr, destBucket);
                    },
                );
                return undefined;

                function continueProcessParts() {
                    // if mpu was completed on backend that stored mpu MD externally,
                    // skip MD processing steps
                    if (completeObjData && skipMpuPartProcessing(completeObjData)) {
                        const dataLocations = [
                            {
                                key: completeObjData.key,
                                size: completeObjData.contentLength,
                                start: 0,
                                dataStoreVersionId: completeObjData.dataStoreVersionId,
                                dataStoreName: storedMetadata.dataStoreName,
                                dataStoreETag: completeObjData.eTag,
                                dataStoreType: completeObjData.dataStoreType,
                            },
                        ];
                        const calculatedSize = completeObjData.contentLength;
                        return next(
                            null,
                            destBucket,
                            objMD,
                            mpuBucket,
                            storedMetadata,
                            completeObjData.eTag,
                            calculatedSize,
                            dataLocations,
                            [mpuOverviewKey],
                            null,
                            completeObjData,
                            totalMPUSize,
                        );
                    }

                    const partsInfo = generateMpuPartStorageInfo(filteredPartsObj.partList);
                    if (partsInfo.error) {
                        return next(partsInfo.error, destBucket);
                    }
                    const { keysToDelete, extraPartLocations } = filteredPartsObj;
                    const { aggregateETag, dataLocations, calculatedSize } = partsInfo;

                    if (completeObjData) {
                        const dataLocations = [
                            {
                                key: completeObjData.key,
                                size: calculatedSize,
                                start: 0,
                                dataStoreName: storedMetadata.dataStoreName,
                                dataStoreETag: aggregateETag,
                                dataStoreType: completeObjData.dataStoreType,
                            },
                        ];
                        return next(
                            null,
                            destBucket,
                            objMD,
                            mpuBucket,
                            storedMetadata,
                            aggregateETag,
                            calculatedSize,
                            dataLocations,
                            keysToDelete,
                            extraPartLocations,
                            completeObjData,
                            totalMPUSize,
                        );
                    }
                    return next(
                        null,
                        destBucket,
                        objMD,
                        mpuBucket,
                        storedMetadata,
                        aggregateETag,
                        calculatedSize,
                        dataLocations,
                        keysToDelete,
                        extraPartLocations,
                        null,
                        totalMPUSize,
                    );
                }
            },
            function prepForStoring(
                destBucket,
                objMD,
                mpuBucket,
                storedMetadata,
                aggregateETag,
                calculatedSize,
                dataLocations,
                keysToDelete,
                extraPartLocations,
                completeObjData,
                totalMPUSize,
                next,
            ) {
                // Store full object size for server access logs
                if (request.serverAccessLog) {
                    // eslint-disable-next-line no-param-reassign
                    request.serverAccessLog.objectSize = calculatedSize;
                }
                const metaHeaders = {};
                const keysNotNeeded = [
                    'initiator',
                    'partLocations',
                    'key',
                    'initiated',
                    'uploadId',
                    'content-type',
                    'expires',
                    'eventualStorageBucket',
                    'dataStoreName',
                    'checksumAlgorithm',
                    'checksumType',
                    'checksumIsDefault',
                ];
                const metadataKeysToPull = Object.keys(storedMetadata).filter(
                    item => keysNotNeeded.indexOf(item) === -1,
                );
                metadataKeysToPull.forEach(item => {
                    metaHeaders[item] = storedMetadata[item];
                });

                const droppedMPUSize = totalMPUSize - calculatedSize;

                const metaStoreParams = {
                    authInfo,
                    objectKey,
                    metaHeaders,
                    uploadId,
                    dataStoreName: storedMetadata.dataStoreName,
                    contentType: storedMetadata['content-type'],
                    cacheControl: storedMetadata['cache-control'],
                    contentDisposition: storedMetadata['content-disposition'],
                    contentEncoding: storedMetadata['content-encoding'],
                    expires: storedMetadata.expires,
                    contentMD5: aggregateETag,
                    size: calculatedSize,
                    multipart: true,
                    isDeleteMarker: false,
                    replicationInfo: getReplicationInfo({
                        s3config: config,
                        objKey: objectKey,
                        bucketMD: destBucket,
                        isMD: false,
                        objSize: calculatedSize,
                        operationType: REPLICATION_ACTION,
                    }),
                    originOp: 's3:ObjectCreated:CompleteMultipartUpload',
                    overheadField: constants.overheadField,
                    log,
                };
                // Data stays in hot storage: the transition is triggered async from the oplog event
                if (!isPutVersion && isColdStorageClass(storedMetadata['x-amz-storage-class'])) {
                    metaStoreParams.amzStorageClass = storedMetadata['x-amz-storage-class'];
                    metaStoreParams.transitionInProgress = true;
                }

                // Persist FULL_OBJECT final-object checksum on the new ObjectMD.
                // COMPOSITE is intentionally skipped to prevent metadata bloat,
                // to be done in S3C-10399.
                if (finalChecksum && finalChecksum.type === 'FULL_OBJECT') {
                    metaStoreParams.checksum = finalChecksum;
                }
                // If key already exists
                if (objMD) {
                    // Re-use creation-time if we can
                    if (objMD['creation-time']) {
                        metaStoreParams.creationTime = objMD['creation-time'];
                        // Otherwise fallback to last-modified
                    } else {
                        metaStoreParams.creationTime = objMD['last-modified'];
                    }
                    // If its a new key, create a new timestamp
                } else {
                    metaStoreParams.creationTime = new Date().toJSON();
                }
                if (storedMetadata['x-amz-tagging']) {
                    metaStoreParams.tagging = storedMetadata['x-amz-tagging'];
                }
                if (storedMetadata.retentionMode && storedMetadata.retentionDate) {
                    metaStoreParams.retentionMode = storedMetadata.retentionMode;
                    metaStoreParams.retentionDate = storedMetadata.retentionDate;
                }
                if (storedMetadata.legalHold) {
                    metaStoreParams.legalHold = storedMetadata.legalHold;
                }
                const serverSideEncryption = storedMetadata['x-amz-server-side-encryption'];
                let pseudoCipherBundle = null;
                if (serverSideEncryption) {
                    const kmsKey = storedMetadata['x-amz-server-side-encryption-aws-kms-key-id'];
                    pseudoCipherBundle = {
                        algorithm: serverSideEncryption,
                        masterKeyId: kmsKey,
                    };
                    setSSEHeaders(responseHeaders, serverSideEncryption, kmsKey);
                }

                if (authInfo.getCanonicalID() !== destBucket.getOwner()) {
                    metaStoreParams.bucketOwnerId = destBucket.getOwner();
                }

                // if x-scal-s3-version-id header is specified, we overwrite the object/version metadata.
                if (isPutVersion) {
                    const options = overwritingVersioning(objMD, metaStoreParams);
                    return process.nextTick(() =>
                        next(
                            null,
                            destBucket,
                            dataLocations,
                            metaStoreParams,
                            mpuBucket,
                            keysToDelete,
                            aggregateETag,
                            objMD,
                            extraPartLocations,
                            pseudoCipherBundle,
                            completeObjData,
                            options,
                            droppedMPUSize,
                        ),
                    );
                }

                if (!destBucket.isVersioningEnabled() && objMD?.archive?.archiveInfo) {
                    // Ensure we trigger a "delete" event in the oplog for the previously archived object
                    metaStoreParams.needOplogUpdate = 's3:ReplaceArchivedObject';
                }

                return versioningPreprocessing(bucketName, destBucket, objectKey, objMD, log, (err, options) => {
                    if (err) {
                        // TODO: check AWS error when user requested a specific
                        // version before any versions have been put
                        const logLvl = err.is.BadRequest ? 'debug' : 'error';
                        log[logLvl]('error getting versioning info', {
                            error: err,
                            method: 'versioningPreprocessing',
                        });
                        return next(err, destBucket);
                    }

                    const location = dataLocations?.[0]?.dataStoreName;
                    if (location === destBucket.getLocationConstraint() && destBucket.isIngestionBucket()) {
                        // If the object is being written to the "ingested" storage location, keep the same
                        // versionId for consistency and to avoid creating an extra version when it gets
                        // ingested
                        const backendVersionId = decodeVID(dataLocations[0].dataStoreVersionId);
                        if (!(backendVersionId instanceof Error)) {
                            options.versionId = backendVersionId; // eslint-disable-line no-param-reassign
                        }
                    }

                    return next(
                        null,
                        destBucket,
                        dataLocations,
                        metaStoreParams,
                        mpuBucket,
                        keysToDelete,
                        aggregateETag,
                        objMD,
                        extraPartLocations,
                        pseudoCipherBundle,
                        completeObjData,
                        options,
                        droppedMPUSize,
                    );
                });
            },
            function storeAsNewObj(
                destinationBucket,
                dataLocations,
                metaStoreParams,
                mpuBucket,
                keysToDelete,
                aggregateETag,
                objMD,
                extraPartLocations,
                pseudoCipherBundle,
                completeObjData,
                options,
                droppedMPUSize,
                next,
            ) {
                const dataToDelete = options.dataToDelete;
                /* eslint-disable no-param-reassign */
                metaStoreParams.versionId = options.versionId;
                metaStoreParams.versioning = options.versioning;
                metaStoreParams.isNull = options.isNull;
                metaStoreParams.deleteNullKey = options.deleteNullKey;
                if (options.extraMD) {
                    Object.assign(metaStoreParams, options.extraMD);
                }
                /* eslint-enable no-param-reassign */

                // For external backends (where completeObjData is not
                // null), the backend key does not change for new versions
                // of the same object (or rewrites for nonversioned
                // buckets), hence the deduplication sanity check does not
                // make sense for external backends.
                if (objMD && !completeObjData) {
                    // An object with the same key already exists, check
                    // if it has been created by the same MPU upload by
                    // checking if any of its internal location keys match
                    // the new keys. In such case, it must be a duplicate
                    // from a retry of a previous failed completion
                    // attempt, hence do the following:
                    //
                    // - skip writing the new metadata key to avoid
                    //   creating a new version pointing to the same data
                    //   keys
                    //
                    // - skip old data locations deletion since the old
                    //   data location keys overlap the new ones (in
                    //   principle they should be fully identical as there
                    //   is no reuse of previous versions' data keys in
                    //   the normal process) - note that the previous
                    //   failed completion attempt may have left orphan
                    //   data keys but we lost track of them so we cannot
                    //   delete them now
                    //
                    // - proceed to the deletion of overview and part
                    //   metadata keys, which are likely to have failed in
                    //   the previous MPU completion attempt
                    //
                    if (!locationKeysHaveChanged(objMD.location, dataLocations)) {
                        log.info('MPU complete request replay detected', {
                            method: 'completeMultipartUpload.storeAsNewObj',
                            bucketName: destinationBucket.getName(),
                            objectKey: metaStoreParams.objectKey,
                            uploadId: metaStoreParams.uploadId,
                        });
                        return next(
                            null,
                            mpuBucket,
                            keysToDelete,
                            aggregateETag,
                            extraPartLocations,
                            destinationBucket,
                            // pass the original version ID as generatedVersionId
                            objMD.versionId,
                            droppedMPUSize,
                        );
                    }
                }
                if (atomicCommit) {
                    // one batch: put the object, delete the overview and every part,
                    // under conditions on the object key, the overview and the parts
                    const mpuOverviewKey = `overview${splitter}${objectKey}${splitter}${uploadId}`;
                    /* eslint-disable no-param-reassign */
                    metaStoreParams.commitBatch = {
                        ops: keysToDelete.map(key => ({ type: 'del', key: mpuNamespace.rawKey(key) })),
                        conditions: [
                            objMD ? { matches: objectKey, tag: getObjectTag(objMD) } : { notExists: objectKey },
                            { matches: mpuNamespace.rawKey(mpuOverviewKey), tag: getObjectTag(overviewMD), raw: true },
                            {
                                prefixMatches: mpuNamespace.rawKey(`${uploadId}${splitter}`),
                                raw: true,
                                entries: Object.fromEntries(
                                    listedParts.map(part => [mpuNamespace.rawKey(part.key), part.tag]),
                                ),
                            },
                        ],
                    };
                    /* eslint-enable no-param-reassign */
                }
                return services.metadataStoreObject(
                    destinationBucket.getName(),
                    dataLocations,
                    pseudoCipherBundle,
                    metaStoreParams,
                    (err, res) => {
                        if (err && atomicCommit && err.is && err.is.PreconditionFailed) {
                            return resolveLostCommit(
                                mpuBucket,
                                keysToDelete,
                                aggregateETag,
                                destinationBucket,
                                next,
                            );
                        }
                        if (err) {
                            log.error('error storing object metadata', { error: err });
                            return next(err, destinationBucket);
                        }

                        setExpirationHeaders(responseHeaders, {
                            lifecycleConfig: destinationBucket.getLifecycleConfiguration(),
                            objectParams: {
                                key: objectKey,
                                date: res.lastModified,
                                tags: res.tags,
                            },
                        });

                        const generatedVersionId = res ? res.versionId : undefined;
                        // in cases where completing mpu overwrites a previous
                        // null version when versioning is suspended or versioning
                        // is not enabled, need to delete pre-existing data
                        // unless the preexisting object and the completed mpu
                        // are on external backends
                        if (dataToDelete) {
                            const newDataStoreName =
                                Array.isArray(dataLocations) && dataLocations[0]
                                    ? dataLocations[0].dataStoreName
                                    : null;
                            return data.batchDelete(dataToDelete, request.method, newDataStoreName, log, err => {
                                if (err) {
                                    return next(err);
                                }
                                return next(
                                    null,
                                    mpuBucket,
                                    keysToDelete,
                                    aggregateETag,
                                    extraPartLocations,
                                    destinationBucket,
                                    generatedVersionId,
                                    droppedMPUSize,
                                );
                            });
                        }
                        return next(
                            null,
                            mpuBucket,
                            keysToDelete,
                            aggregateETag,
                            extraPartLocations,
                            destinationBucket,
                            generatedVersionId,
                            droppedMPUSize,
                        );
                    },
                );
            },
            function deletePartsMetadata(
                mpuBucket,
                keysToDelete,
                aggregateETag,
                extraPartLocations,
                destinationBucket,
                generatedVersionId,
                droppedMPUSize,
                next,
            ) {
                if (atomicCommit) {
                    // already deleted by the commit batch
                    return next(
                        null,
                        extraPartLocations,
                        destinationBucket,
                        aggregateETag,
                        generatedVersionId,
                        droppedMPUSize,
                    );
                }
                return services.batchDeleteObjectMetadata(mpuBucket.getName(), keysToDelete, log, err => {
                    if (err) {
                        if (err.is?.DeleteConflict) {
                            // DeleteConflict should trigger automatic retry
                            // Convert to InternalError to make it retryable
                            const customErr = errorInstances.InternalError.customizeDescription(
                                'conflict deleting MPU parts metadata',
                            );

                            return next(
                                customErr,
                                extraPartLocations,
                                destinationBucket,
                                aggregateETag,
                                generatedVersionId,
                                droppedMPUSize,
                            );
                        }

                        // For NoSuchKey and other errors, return them as-is
                        // NoSuchKey is non-retryable, InternalError and others are retryable
                        return next(
                            err,
                            extraPartLocations,
                            destinationBucket,
                            aggregateETag,
                            generatedVersionId,
                            droppedMPUSize,
                        );
                    }

                    return next(
                        null,
                        extraPartLocations,
                        destinationBucket,
                        aggregateETag,
                        generatedVersionId,
                        droppedMPUSize,
                    );
                });
            },
            function batchDeleteExtraParts(
                extraPartLocations,
                destinationBucket,
                aggregateETag,
                generatedVersionId,
                droppedMPUSize,
                next,
            ) {
                if (extraPartLocations && extraPartLocations.length > 0) {
                    return data.batchDelete(extraPartLocations, request.method, null, log, err => {
                        if (err) {
                            // Extra part deletion failure should not fail the operation
                            // The S3 object was created successfully and MPU metadata was cleaned up
                            // Orphaned extra parts are acceptable since the main operation succeeded
                            log.warn('failed to delete extra parts, keeping orphan but returning success', {
                                method: 'completeMultipartUpload',
                                extraPartLocationsCount: extraPartLocations.length,
                                error: err,
                            });
                        }
                        return next(null, destinationBucket, aggregateETag, generatedVersionId, droppedMPUSize);
                    });
                }
                return next(null, destinationBucket, aggregateETag, generatedVersionId, droppedMPUSize);
            },
            function updateQuotas(destinationBucket, aggregateETag, generatedVersionId, droppedMPUSize, next) {
                return validateQuotas(
                    request,
                    destinationBucket,
                    request.accountQuotas,
                    ['objectDelete'],
                    'objectDelete',
                    -droppedMPUSize,
                    false,
                    log,
                    err => {
                        if (err) {
                            // Ignore error, as the data has been deleted already: only inflight count
                            // has not been updated, and will be eventually consistent anyway
                            log.warn('failed to update inflights', {
                                method: 'completeMultipartUpload',
                                error: err,
                            });
                        }
                        return next(null, destinationBucket, aggregateETag, generatedVersionId);
                    },
                );
            },
        ],
        (err, destinationBucket, aggregateETag, generatedVersionId) => {
            if (err === retryCompleteSignal) {
                // the upload is still open but changed under us: start over
                const retries = request._completeCommitRetries || 0;
                if (retries >= MAX_COMMIT_RETRIES) {
                    return callback(errors.ServiceUnavailable);
                }
                request._completeCommitRetries = retries + 1; // eslint-disable-line no-param-reassign
                const delay = (COMMIT_RETRY_BASE_DELAY_MS * 2 ** retries * (1 + Math.random())) / 2;
                return setTimeout(() => completeMultipartUpload(authInfo, request, log, callback), delay);
            }
            const corsHeaders = collectCorsHeaders(request.headers.origin, request.method, destinationBucket);
            if (err) {
                return callback(err, null, corsHeaders);
            }
            if (generatedVersionId) {
                corsHeaders['x-amz-version-id'] = versionIdUtils.encode(generatedVersionId);
            }
            Object.assign(responseHeaders, corsHeaders);

            const vcfg = destinationBucket.getVersioningConfiguration();
            const isVersionedObj = vcfg && vcfg.Status === 'Enabled';

            xmlParams.eTag = `"${aggregateETag}"`;
            if (finalChecksum) {
                xmlParams.checksumAlgorithm = finalChecksum.algorithm;
                xmlParams.checksumValue = finalChecksum.value;
                xmlParams.checksumType = finalChecksum.type;
            }
            const xml = convertToXml('completeMultipartUpload', xmlParams);
            pushMetric('completeMultipartUpload', log, {
                oldByteLength: isVersionedObj ? null : oldByteLength,
                authInfo,
                canonicalID: destinationBucket.getOwner(),
                bucket: bucketName,
                keys: [objectKey],
                versionId: generatedVersionId,
                numberOfObjects: !generatedVersionId && oldByteLength !== null ? 0 : 1,
                location: destinationBucket.getLocationConstraint(),
            });
            return callback(null, xml, responseHeaders);
        },
    );
}

module.exports = completeMultipartUpload;
module.exports.validatePerPartChecksums = validatePerPartChecksums;
module.exports.computeFinalChecksum = computeFinalChecksum;
