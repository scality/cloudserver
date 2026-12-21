const async = require('async');
const crypto = require('crypto');
const { algorithms, errors, jsutil } = require('@scality/arsenal');

const kms = require('../../../kms/wrapper');
const { buildSourcePartsStream } = require('./sourceChecksum');

// `<part number>:<MD5 of the part's plaintext>`
const partETagPattern = /^\d+:([0-9a-f]{32})$/;
// Size of the MD5: a wrong key matches a part of this size once in 2^128
const minCheckedPartSize = 16;

// On every part copy of a multipart self-copy, the check finds which master
// key decrypts the source: it decrypts one part of the source with each
// candidate master key, at most 3, and compares the MD5 of the result with the
// MD5 recorded for that part. For a source written by a single PutObject, that
// part is the whole object.
// This cache keeps the MD5 of each decryption, by part and master key. The
// data at a location never changes, so an entry never goes stale. A part copy
// uses the MD5 in this cache, if there is one, instead of reading the part
// again. Each cloudserver worker process has its own cache.
// A multipart self-copy uses at most 3 entries, whatever the number of parts of
// the source: 1000 entries serve more than 300 multipart self-copies in
// progress in one worker.
const maxCachedMD5s = 1000;
const decryptedMD5s = new algorithms.cache.LRUCache(maxCachedMD5s);
// Reads in progress, by the same key as decryptedMD5s: the callbacks waiting
// for each
const pendingMD5s = new Map();

/**
 * Find the encrypted part of the data, with an MD5, to decrypt with each
 * candidate key. A part is an MPU part, or the whole object if it was not
 * uploaded in parts.
 *
 * An MPU part written by UploadPartCopy can span several locations, and each
 * of them carries the MD5 of the whole part in its dataStoreETag. So a part is
 * the run of consecutive locations that share a dataStoreETag.
 *
 * A wrong key can, by chance, decrypt a small part to its original content: one
 * key in 256 does it for a part of one byte, and any key for an empty part. So
 * the smallest part of at least minCheckedPartSize bytes is picked, or the
 * largest part if there is none. Every part of a multipart upload but the last
 * is at least 5 MiB, so only an object of one part has none, and checking it
 * checks the whole content.
 *
 * @param {Array} dataLocator - source data locations
 * @returns {object|null} the part's locations, MD5 and size, or null if no
 * encrypted part has an MD5
 */
function _partToCheck(dataLocator) {
    const parts = [];
    for (const location of dataLocator) {
        const part = parts[parts.length - 1];
        if (part && location.dataStoreETag === part.dataStoreETag) {
            part.locations.push(location);
            part.size += Number(location.size);
        } else {
            parts.push({
                dataStoreETag: location.dataStoreETag,
                locations: [location],
                size: Number(location.size),
            });
        }
    }
    const hasEncryptedMD5 = part =>
        partETagPattern.test(part.dataStoreETag) && part.locations.every(location => location.cipheredDataKey);
    const isPreferred = (part, other) =>
        part.size >= minCheckedPartSize && other.size >= minCheckedPartSize
            ? part.size < other.size
            : part.size > other.size;
    const chosen = parts
        .filter(hasEncryptedMD5)
        .reduce((best, part) => (!best || isPreferred(part, best) ? part : best), null);
    if (!chosen) {
        return null;
    }
    return { locations: chosen.locations, md5: partETagPattern.exec(chosen.dataStoreETag)[1], size: chosen.size };
}

/**
 * Read the locations' data, decrypted with masterKeyId, and compute its MD5.
 *
 * @param {Array} locations - data locations, in order
 * @param {string} masterKeyId - master key to decrypt the data with
 * @param {object} log - request logger
 * @param {function} cb - cb(err, md5): md5 is the hex digest
 * @returns {undefined}
 */
function _readMD5WithKey(locations, masterKeyId, log, cb) {
    const done = jsutil.once(cb);
    const hash = crypto.createHash('md5');
    const stream = buildSourcePartsStream(
        locations.map(location => ({ ...location, masterKeyId })),
        log,
    );
    stream.on('data', chunk => hash.update(chunk));
    stream.once('error', done);
    stream.once('end', () => done(null, hash.digest('hex')));
}

/**
 * Compute the MD5 of the locations' data, decrypted with masterKeyId: read the
 * data unless this process has already read it with this key, or is reading
 * it. A read error is not kept.
 *
 * @param {Array} locations - data locations, in order
 * @param {string} masterKeyId - master key to decrypt the data with
 * @param {object} log - request logger
 * @param {function} cb - cb(err, md5): md5 is the hex digest
 * @returns {undefined}
 */
function _md5WithKey(locations, masterKeyId, log, cb) {
    const cacheKey = crypto
        .createHash('sha256')
        .update(
            JSON.stringify([
                masterKeyId,
                locations.map(location => [
                    location.dataStoreName,
                    location.key,
                    location.dataStoreVersionId,
                    location.cipheredDataKey,
                ]),
            ]),
        )
        .digest('hex');
    const md5 = decryptedMD5s.get(cacheKey);
    if (md5) {
        return process.nextTick(cb, null, md5);
    }
    const waiting = pendingMD5s.get(cacheKey);
    if (waiting) {
        waiting.push(cb);
        return undefined;
    }
    pendingMD5s.set(cacheKey, [cb]);
    return _readMD5WithKey(locations, masterKeyId, log, (err, readMD5) => {
        const callbacks = pendingMD5s.get(cacheKey);
        pendingMD5s.delete(cacheKey);
        if (!err) {
            decryptedMD5s.add(cacheKey, readMD5);
        }
        callbacks.forEach(callback => callback(err, readMD5));
    });
}

/**
 * Find which master key decrypts the source data correctly: read one part,
 * decrypted with each candidate key in turn, and compare its MD5 with the
 * MD5 recorded for the part.
 *
 * @param {Array} dataLocator - source data locations
 * @param {Array} candidateKeyIds - master key IDs, in the order to try
 * @param {object} log - request logger
 * @param {function} cb - cb(err, masterKeyId, reason): masterKeyId is the
 * first candidate that decrypts the data, or null with the reason when none
 * does or the data has no MD5 to check; err is the first read error, returned
 * when no candidate decrypts the data
 * @returns {undefined}
 */
function findSourceMasterKey(dataLocator, candidateKeyIds, log, cb) {
    const part = _partToCheck(dataLocator);
    if (!part) {
        return process.nextTick(cb, null, null, 'no MD5 recorded for the encrypted data');
    }
    const keyIds = candidateKeyIds.filter(
        (keyId, i) => keyId && !candidateKeyIds.slice(0, i).some(other => kms.isSameMasterKey(other, keyId, log)),
    );
    let firstReadError = null;
    return async.detectSeries(
        keyIds,
        (keyId, next) =>
            _md5WithKey(part.locations, keyId, log, (err, md5) => {
                if (err) {
                    log.debug('cannot read the source data with a candidate master key', {
                        masterKeyId: keyId,
                        error: err,
                    });
                    if (!firstReadError) {
                        firstReadError = err;
                    }
                    return next(null, false);
                }
                return next(null, md5 === part.md5);
            }),
        (err, keyId) => {
            if (keyId) {
                return cb(null, keyId);
            }
            if (firstReadError) {
                return cb(firstReadError);
            }
            return cb(null, null, 'no candidate master key decrypts the data');
        },
    );
}

/**
 * Tell whether the copy replaces its own source, without keeping the source as
 * another version: if the copy rewrites the data, the source's data is deleted.
 *
 * @param {boolean} sourceIsDestination - source key == destination key
 * @param {BucketInfo} destBucketMD - destination bucket metadata
 * @returns {boolean} true if the copy replaces its source
 */
function overwritesSource(sourceIsDestination, destBucketMD) {
    const vcfg = destBucketMD.getVersioningConfiguration();
    const isVersionedObj = vcfg && vcfg.Status === 'Enabled';
    return sourceIsDestination && !isVersionedObj;
}

/**
 * Before a copy rewrites the data of the object it replaces, find which master
 * key decrypts that data, and set it on the locations the copy reads. Try the
 * master key in the object metadata, then the one recorded on the locations,
 * then the destination's.
 *
 * @param {Array} sourceLocations - source data locations, whole parts
 * @param {Array} dataLocator - locations the copy reads, set to the key found
 * @param {object} masterKeyIds - candidate keys
 * @param {string} [masterKeyIds.objectMasterKeyId] - key in the object metadata
 * @param {string} masterKeyIds.recordedMasterKeyId - key recorded on the locations
 * @param {string} [masterKeyIds.destMasterKeyId] - key of the destination
 * @param {object} logFields - fields naming the object in the logs
 * @param {object} log - request logger
 * @param {function} cb - cb(err): InternalError when no key decrypts the data
 * @returns {undefined}
 */
function setSourceMasterKey(
    sourceLocations,
    dataLocator,
    { objectMasterKeyId, recordedMasterKeyId, destMasterKeyId },
    logFields,
    log,
    cb,
) {
    return findSourceMasterKey(
        sourceLocations,
        [objectMasterKeyId, recordedMasterKeyId, destMasterKeyId],
        log,
        (err, masterKeyId, reason) => {
            if (err) {
                return cb(err);
            }
            if (!masterKeyId) {
                log.error('refusing to rewrite the data of a self-copy', {
                    ...logFields,
                    objectMasterKeyId,
                    candidateMasterKeyIds: [recordedMasterKeyId, destMasterKeyId],
                    reason,
                });
                return cb(errors.InternalError);
            }
            if (masterKeyId !== objectMasterKeyId) {
                log.info('source data is not encrypted with the master key in its metadata', {
                    ...logFields,
                    objectMasterKeyId,
                    masterKeyId,
                });
                for (let i = 0; i < dataLocator.length; i++) {
                    // eslint-disable-next-line no-param-reassign
                    dataLocator[i].masterKeyId = masterKeyId;
                }
            }
            return cb();
        },
    );
}

module.exports = { findSourceMasterKey, overwritesSource, setSourceMasterKey, _partToCheck };
