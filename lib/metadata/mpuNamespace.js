/**
 * Experiment: the MPU keys live in the bucket itself, under the v1 prefix \x7fU, instead of
 * in a shadow bucket. The shadow bucket's key formats are kept as is: the overview key
 * `overview..|..<key>..|..<uploadId>` becomes `\x7fUoverview..|..<key>..|..<uploadId>` and the
 * part key `<uploadId>..|..<00001>` becomes `\x7fU<uploadId>..|..<00001>`.
 *
 * The MPU code keeps addressing `mpuShadowBucket<bucket>`; the metadata calls on that name are
 * redirected here to raw keys of `<bucket>`, through bucketd's raw reads (`raw=true`), Basic
 * listings and batches. Not redirected: listMultipartUploads (NotImplemented).
 */
const { errors } = require('@scality/arsenal');
const constants = require('../../constants');

const MPU_PREFIX = '\x7fU';

function isMpuBucket(bucketName) {
    return typeof bucketName === 'string' && bucketName.startsWith(constants.mpuBucketPrefix);
}

function mainBucketName(mpuBucketName) {
    return mpuBucketName.slice(constants.mpuBucketPrefix.length);
}

function rawKey(key) {
    return `${MPU_PREFIX}${key}`;
}

function inc(str) {
    return `${str.slice(0, -1)}${String.fromCharCode(str.charCodeAt(str.length - 1) + 1)}`;
}

/**
 * Map conditions on MPU keys to conditions on the raw keys
 *
 * @param {object[]} [conditions] - conditions naming MPU keys
 * @return {object[]|undefined} - conditions naming raw keys
 */
function rawConditions(conditions) {
    if (!conditions) {
        return undefined;
    }
    return conditions.map(condition => {
        const out = { raw: true };
        ['notExists', 'exists', 'matches', 'prefixMatches'].forEach(field => {
            if (condition[field] !== undefined) {
                out[field] = rawKey(condition[field]);
            }
        });
        if (condition.tag !== undefined) {
            out.tag = condition.tag;
        }
        if (condition.entries !== undefined) {
            out.entries = Object.fromEntries(Object.entries(condition.entries).map(([k, tag]) => [rawKey(k), tag]));
        }
        return out;
    });
}

function install(metadata) {
    const orig = {
        getBucket: metadata.getBucket.bind(metadata),
        createBucket: metadata.createBucket.bind(metadata),
        deleteBucket: metadata.deleteBucket.bind(metadata),
        getObjectMD: metadata.getObjectMD.bind(metadata),
        putObjectMD: metadata.putObjectMD.bind(metadata),
        deleteObjectMD: metadata.deleteObjectMD.bind(metadata),
        listObject: metadata.listObject.bind(metadata),
        listMultipartUploads: metadata.listMultipartUploads.bind(metadata),
        execBatch: metadata.execBatch.bind(metadata),
    };

    /* eslint-disable no-param-reassign */
    metadata.getBucket = (bucketName, log, cb) => {
        if (!isMpuBucket(bucketName)) {
            return orig.getBucket(bucketName, log, cb);
        }
        // the bucket itself, seen under the shadow bucket's name
        return orig.getBucket(mainBucketName(bucketName), log, (err, bucket) => {
            if (err) {
                return cb(err);
            }
            const mpuBucket = Object.create(bucket);
            mpuBucket.getName = () => bucketName;
            return cb(null, mpuBucket);
        });
    };

    metadata.createBucket = (bucketName, bucketMD, log, cb) =>
        isMpuBucket(bucketName) ? process.nextTick(cb) : orig.createBucket(bucketName, bucketMD, log, cb);

    metadata.deleteBucket = (bucketName, log, cb) =>
        isMpuBucket(bucketName) ? process.nextTick(cb) : orig.deleteBucket(bucketName, log, cb);

    metadata.getObjectMD = (bucketName, key, params, log, cb) => {
        if (!isMpuBucket(bucketName)) {
            return orig.getObjectMD(bucketName, key, params, log, cb);
        }
        return orig.getObjectMD(mainBucketName(bucketName), rawKey(key), Object.assign({}, params, { raw: true }),
            log, cb);
    };

    metadata.execBatch = (bucketName, batch, params, log, cb) => {
        if (!isMpuBucket(bucketName)) {
            return orig.execBatch(bucketName, batch, params, log, cb);
        }
        const rawBatch = batch.map(op => Object.assign({}, op, { key: rawKey(op.key) }));
        const rawParams = Object.assign({}, params, { conditions: rawConditions(params && params.conditions) });
        if (rawParams.conditions === undefined) {
            delete rawParams.conditions;
        }
        return orig.execBatch(mainBucketName(bucketName), rawBatch, rawParams, log, cb);
    };

    metadata.putObjectMD = (bucketName, key, objVal, params, log, cb) => {
        if (!isMpuBucket(bucketName)) {
            return orig.putObjectMD(bucketName, key, objVal, params, log, cb);
        }
        const value = typeof objVal.getValue === 'function' ? objVal.getValue() : objVal;
        return metadata.execBatch(bucketName, [{ type: 'put', key, value: JSON.stringify(value) }],
            { conditions: params && params.conditions }, log, err => cb(err));
    };

    metadata.deleteObjectMD = (bucketName, key, params, log, cb, originOp) => {
        if (!isMpuBucket(bucketName)) {
            return orig.deleteObjectMD(bucketName, key, params, log, cb, originOp);
        }
        return metadata.execBatch(bucketName, [{ type: 'del', key }],
            { conditions: params && params.conditions }, log, err => cb(err));
    };

    // Delimiter-like listing of the MPU keys: { prefix, marker, maxKeys }
    metadata.listObject = (bucketName, listingParams, log, cb) => {
        if (!isMpuBucket(bucketName)) {
            return orig.listObject(bucketName, listingParams, log, cb);
        }
        const prefix = rawKey(listingParams.prefix || '');
        const maxKeys = listingParams.maxKeys || 1000;
        const params = { listingType: 'Basic', lt: inc(prefix), maxKeys };
        if (listingParams.marker) {
            params.gt = rawKey(listingParams.marker);
        } else {
            params.gte = prefix;
        }
        return metadata.client.listObject(mainBucketName(bucketName), params, log, (err, entries) => {
            if (err) {
                return cb(err);
            }
            let contents;
            try {
                contents = metadata._listingParser(entries.map(entry => ({
                    key: entry.key.slice(MPU_PREFIX.length),
                    value: entry.value,
                    tag: entry.tag,
                })));
            } catch (parseErr) {
                log.error('error parsing MPU keys listing', { error: parseErr.message });
                return cb(errors.InternalError);
            }
            const isTruncated = entries.length >= maxKeys;
            return cb(null, {
                Contents: contents,
                CommonPrefixes: [],
                IsTruncated: isTruncated,
                NextMarker: isTruncated ? contents[contents.length - 1].key : undefined,
            });
        });
    };

    metadata.listMultipartUploads = (bucketName, params, log, cb) => {
        if (!isMpuBucket(bucketName)) {
            return orig.listMultipartUploads(bucketName, params, log, cb);
        }
        return process.nextTick(cb, errors.NotImplemented);
    };
    /* eslint-enable no-param-reassign */
    return metadata;
}

module.exports = { install, rawKey, MPU_PREFIX };
