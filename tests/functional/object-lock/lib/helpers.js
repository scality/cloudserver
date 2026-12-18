// Shared helpers of the Object Lock conformance suite: bucket names, lock buckets, XML bodies,
// assertions and cleanup.
//
// The expected results come from AWS. Rules that keep a run on AWS safe:
// - A COMPLIANCE lock can't be removed by anyone, root included: keep it under
//   MAX_COMPLIANCE_SECONDS (use compliance()).
// - Never write an object while the bucket default rule is COMPLIANCE.
const assert = require('assert');
const crypto = require('crypto');
const zlib = require('zlib');
const { setTimeout: sleep } = require('timers/promises');
const {
    CreateBucketCommand,
    DeleteBucketCommand,
    DeleteBucketPolicyCommand,
    GetObjectRetentionCommand,
    ListObjectVersionsCommand,
    PutBucketVersioningCommand,
    PutObjectLegalHoldCommand,
} = require('@aws-sdk/client-s3');

const { sdk, req, md5, onAws } = require('./client');

// A test that S3C fails today runs on AWS only. Put the S3C ticket of the gap in a comment
// above it, and change it back to it() in the PR that fixes the gap.
// OBJECT_LOCK_RUN_GAPS=true runs it against S3C too, to see which gaps are fixed.
const itSkipOnS3C = onAws || process.env.OBJECT_LOCK_RUN_GAPS ? it : it.skip;

const MAX_COMPLIANCE_SECONDS = 120;
// Cleanup may wait for short COMPLIANCE locks to expire, and AWS can be slow to answer.
const CLEANUP_TIMEOUT = 10 * 60 * 1000;
const NS = 'xmlns="http://s3.amazonaws.com/doc/2006-03-01/"';
const created = new Set();
const runId = `${Date.now().toString(36)}${crypto.randomBytes(2).toString('hex')}`;
let seq = 0;

function bucketName(tag) {
    seq += 1;
    const safeTag = (tag || 'b')
        .toLowerCase()
        .replace(/[^a-z0-9-]/g, '-')
        .slice(0, 20);
    return `oltest-${runId}-${seq}-${safeTag}`.slice(0, 63).replace(/-+$/, '');
}

function track(bucket) {
    created.add(bucket);
    return bucket;
}

async function createBucket(tag, { lock = false, versioning = false } = {}) {
    const Bucket = track(bucketName(tag));
    await sdk.send(new CreateBucketCommand({ Bucket, ObjectLockEnabledForBucket: lock || undefined }));
    if (versioning && !lock) {
        await sdk.send(new PutBucketVersioningCommand({ Bucket, VersioningConfiguration: { Status: 'Enabled' } }));
    }
    return Bucket;
}

const createLockBucket = tag => createBucket(tag, { lock: true });

/** ISO date `seconds` from now, in whole seconds. */
function soon(seconds) {
    return new Date(Math.floor(Date.now() / 1000) * 1000 + seconds * 1000).toISOString().replace('.000Z', 'Z');
}

/** ISO date of a COMPLIANCE lock short enough to expire during the run. */
function compliance(seconds) {
    if (seconds > MAX_COMPLIANCE_SECONDS) {
        throw new Error(`COMPLIANCE lock of ${seconds}s is over ${MAX_COMPLIANCE_SECONDS}s`);
    }
    return soon(seconds);
}

// An XML element, or nothing when the value is undefined or null.
function xmlElement(name, value) {
    if (value === undefined || value === null) {
        return '';
    }
    return `<${name}>${value}</${name}>`;
}

/**
 * Body of PutObjectLockConfiguration.
 * @param {object} [cfg] - configuration
 * @param {string|null} [cfg.enabled='Enabled'] - ObjectLockEnabled, null to leave it out
 * @param {string} [cfg.mode] - DefaultRetention Mode
 * @param {*} [cfg.days] - DefaultRetention Days
 * @param {*} [cfg.years] - DefaultRetention Years
 * @param {string} [cfg.raw] - body to send as is, instead of the elements above
 * @returns {string} the XML body
 */
function lockConfigXml({ enabled = 'Enabled', mode, days, years, raw } = {}) {
    if (raw !== undefined) {
        return raw;
    }
    const retention = xmlElement('Mode', mode) + xmlElement('Days', days) + xmlElement('Years', years);
    const rule = retention && `<Rule><DefaultRetention>${retention}</DefaultRetention></Rule>`;
    const lockEnabled = xmlElement('ObjectLockEnabled', enabled);
    return `<ObjectLockConfiguration ${NS}>${lockEnabled}${rule}</ObjectLockConfiguration>`;
}

// Raw wrappers, so every test sends the same bytes to S3C and to AWS.
const putLockConfig = (bucket, cfg, headers) =>
    req({ method: 'PUT', bucket, query: { 'object-lock': '' }, body: lockConfigXml(cfg), headers });
const getLockConfig = (bucket, headers) => req({ method: 'GET', bucket, query: { 'object-lock': '' }, headers });
const putObject = (bucket, key, { body = 'data', headers } = {}) => req({ method: 'PUT', bucket, key, body, headers });
const headObject = (bucket, key, versionId) => req({ method: 'HEAD', bucket, key, query: { versionId } });

function deleteObject(bucket, key, { versionId, bypass, headers } = {}) {
    const requestHeaders = { ...headers };
    if (bypass) {
        requestHeaders['x-amz-bypass-governance-retention'] = 'true';
    }
    return req({ method: 'DELETE', bucket, key, query: { versionId }, headers: requestHeaders });
}

/**
 * Check the status and error code of a raw response, with the response in the failure message.
 * @param {object} res - response from req()
 * @param {number} status - expected HTTP status
 * @param {string} [code] - expected error code
 * @returns {undefined}
 */
function expectStatus(res, status, code) {
    const ctx = `got ${res.status} ${res.code || ''} ${res.message || ''}\n${res.body.slice(0, 400)}`;
    assert.strictEqual(res.status, status, ctx);
    if (code !== undefined) {
        assert.strictEqual(res.code, code, ctx);
    }
}

/** x-amz-checksum-crc32 value of a body: big-endian CRC32, base64. */
function crc32b64(body) {
    const crc = Buffer.alloc(4);
    crc.writeUInt32BE(zlib.crc32(body) >>> 0);
    return crc.toString('base64');
}

async function listAll(Bucket) {
    const versions = [];
    let page = {};
    do {
        page = await sdk.send(
            new ListObjectVersionsCommand({
                Bucket,
                KeyMarker: page.NextKeyMarker,
                VersionIdMarker: page.NextVersionIdMarker,
            }),
        );
        for (const { Key, VersionId } of page.Versions || []) {
            versions.push({ Key, VersionId, isDeleteMarker: false });
        }
        for (const { Key, VersionId } of page.DeleteMarkers || []) {
            versions.push({ Key, VersionId, isDeleteMarker: true });
        }
    } while (page.IsTruncated);
    return versions;
}

/** When a version's lock ends, in ms. Without a readable retention, try again in 5 s. */
async function retainUntil(Bucket, { Key, VersionId }) {
    const res = await sdk.send(new GetObjectRetentionCommand({ Bucket, Key, VersionId })).catch(() => null);
    const date = res?.Retention?.RetainUntilDate;
    if (!date) {
        return Date.now() + 5000;
    }
    return new Date(date).getTime();
}

/** Delete one version, after removing its legal hold. Returns false when a lock keeps it. */
async function deleteVersion(Bucket, { Key, VersionId, isDeleteMarker }) {
    if (!isDeleteMarker) {
        const legalHoldOff = { Bucket, Key, VersionId, LegalHold: { Status: 'OFF' } };
        // Fails on a bucket without Object Lock, where there is no hold to remove.
        await sdk.send(new PutObjectLegalHoldCommand(legalHoldOff)).catch(() => {});
    }
    let res = await deleteObject(Bucket, Key, { versionId: VersionId, bypass: true });
    // AWS refuses the bypass header on a bucket without Object Lock.
    if (res.status >= 300) {
        res = await deleteObject(Bucket, Key, { versionId: VersionId });
    }
    return res.status < 300;
}

/** Delete every version once. Returns when the last lock that kept a version ends, 0 when none did. */
async function deleteVersions(Bucket) {
    let lockedUntil = 0;
    for (const version of await listAll(Bucket)) {
        const deleted = await deleteVersion(Bucket, version);
        if (!deleted) {
            lockedUntil = Math.max(lockedUntil, await retainUntil(Bucket, version));
        }
    }
    return lockedUntil;
}

/** Empty and delete one bucket, waiting for short COMPLIANCE locks. Returns what was left. */
async function cleanBucket(Bucket) {
    // Fails when the bucket has no policy: nothing to remove.
    await sdk.send(new DeleteBucketPolicyCommand({ Bucket })).catch(() => {});
    const deadline = Date.now() + (MAX_COMPLIANCE_SECONDS + 30) * 1000;
    try {
        let lockedUntil = await deleteVersions(Bucket);
        while (lockedUntil) {
            if (lockedUntil > deadline) {
                return `${Bucket}: locked until ${new Date(lockedUntil).toISOString()}`;
            }
            await sleep(Math.max(1000, lockedUntil - Date.now() + 1500));
            lockedUntil = await deleteVersions(Bucket);
        }
        await sdk.send(new DeleteBucketCommand({ Bucket }));
    } catch (err) {
        if (err.name !== 'NoSuchBucket') {
            return `${Bucket}: ${err.name} ${err.message}`;
        }
    }
    return null;
}

/** Delete every bucket the file created. Call it in an after() hook. */
async function cleanupAll() {
    const left = await Promise.all(
        [...created].map(bucket => cleanBucket(bucket).catch(err => `${bucket}: ${err.message}`)),
    );
    created.clear();
    const kept = left.filter(Boolean);
    if (kept.length) {
        process.stderr.write(`buckets left behind:\n  ${kept.join('\n  ')}\n`);
    }
}

module.exports = {
    CLEANUP_TIMEOUT,
    NS,
    itSkipOnS3C,
    bucketName,
    track,
    createBucket,
    createLockBucket,
    cleanupAll,
    soon,
    compliance,
    crc32b64,
    lockConfigXml,
    putLockConfig,
    getLockConfig,
    putObject,
    headObject,
    expectStatus,
    md5,
    req,
};
