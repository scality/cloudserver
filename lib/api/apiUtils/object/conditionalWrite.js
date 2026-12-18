const { errors, errorInstances } = require('@scality/arsenal');

const { config } = require('../../../Config');
const metadata = require('../../../metadata/wrapper');

/**
 * Parse the If-None-Match and If-Match headers of a write (PutObject,
 * CompleteMultipartUpload).
 *
 * @param {object} request - http request
 * @param {boolean} isPutVersion - true when x-scal-s3-version-id is present
 * @return {{error: ArsenalError}|{conditionalWrite: (object|null)}}
 *   conditionalWrite is null when no header is present or the feature is disabled,
 *   else { ifNoneMatch: true } and/or { ifMatch: string[] } (ETags without quotes)
 */
function getConditionalWrite(request, isPutVersion) {
    if (config.conditionalWrites.enabled === false) {
        return { conditionalWrite: null };
    }
    const ifNoneMatchHeader = request.headers['if-none-match'];
    const ifMatchHeader = request.headers['if-match'];
    if (ifNoneMatchHeader === undefined && ifMatchHeader === undefined) {
        return { conditionalWrite: null };
    }
    const conditionalWrite = {};
    if (ifNoneMatchHeader !== undefined) {
        if (ifNoneMatchHeader.trim() !== '*') {
            return {
                error: errorInstances.NotImplemented.customizeDescription(
                    'If-None-Match on a write only supports the value *',
                ),
            };
        }
        conditionalWrite.ifNoneMatch = true;
    }
    if (ifMatchHeader !== undefined) {
        const items = ifMatchHeader.split(',').map(item => item.trim());
        if (items.includes('*')) {
            return {
                error: errorInstances.NotImplemented.customizeDescription(
                    'If-Match on a write does not support the value *',
                ),
            };
        }
        conditionalWrite.ifMatch = items
            .filter(item => item && !item.startsWith('W/'))
            .map(item => (item.length >= 2 && item.startsWith('"') && item.endsWith('"') ? item.slice(1, -1) : item));
    }
    if (isPutVersion) {
        return {
            error: errorInstances.NotImplemented.customizeDescription(
                'Conditional writes are not supported with x-scal-s3-version-id',
            ),
        };
    }
    // an older metadata library without the capability cannot check atomically
    if (typeof metadata.supportsConditionalPut !== 'function' || !metadata.supportsConditionalPut()) {
        return {
            error: errorInstances.NotImplemented.customizeDescription(
                'Conditional writes are not supported by the metadata backend',
            ),
        };
    }
    return { conditionalWrite };
}

/**
 * Early check of a conditional write against the object metadata read at the
 * start of the request. Not atomic: the metadata backend checks again.
 *
 * @param {object} conditionalWrite - result of getConditionalWrite
 * @param {object|undefined} objMD - current object metadata
 * @return {ArsenalError|null} the error to return, or null when it holds
 */
function checkConditionalWrite(conditionalWrite, objMD) {
    const exists = Boolean(objMD) && objMD.isDeleteMarker !== true;
    if (conditionalWrite.ifMatch) {
        if (!exists) {
            return errors.NoSuchKey;
        }
        if (!conditionalWrite.ifMatch.includes(objMD['content-md5'])) {
            return errors.PreconditionFailed;
        }
    }
    if (conditionalWrite.ifNoneMatch && exists) {
        return errors.PreconditionFailed;
    }
    return null;
}

/**
 * @param {object} conditionalWrite - result of getConditionalWrite
 * @param {object|undefined} objMD - current object metadata
 * @return {{ifNoneMatch: '*'}|{ifMatch: string}} the options for metadata.putObjectMD
 */
function conditionalPutOptions(conditionalWrite, objMD) {
    if (conditionalWrite.ifMatch) {
        const current = objMD && objMD['content-md5'];
        const matched = conditionalWrite.ifMatch.find(etag => etag === current);
        if (matched !== undefined) {
            return { ifMatch: matched };
        }
        return { ifMatch: conditionalWrite.ifMatch.length > 0 ? conditionalWrite.ifMatch[0] : '' };
    }
    return { ifNoneMatch: '*' };
}

/**
 * @param {ArsenalError} err - error from the metadata backend
 * @return {boolean} true when err is a rejection of the condition by the metadata backend
 */
function isConditionalRejection(err) {
    return Boolean(err?.is?.PreconditionFailed || err?.is?.ConditionalRequestConflict || err?.is?.NoSuchKey);
}

module.exports = {
    getConditionalWrite,
    checkConditionalWrite,
    conditionalPutOptions,
    isConditionalRejection,
};
