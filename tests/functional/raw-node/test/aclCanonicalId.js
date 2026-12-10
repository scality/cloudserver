const assert = require('assert');

const { makeS3Request } = require('../utils/makeRequest');

const authCredentials = {
    accessKey: 'accessKey1',
    secretKey: 'verySecretKey1',
};
const ownerId = '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be';
// The canonical id of accessKey2.
const otherId = '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2bf';
const bucket = 'rawnode-acl-canonical-id';
const objectKey = 'src';
const allUsers = 'http://acs.amazonaws.com/groups/global/AllUsers';

function request(params) {
    const headers = { 'content-length': Buffer.byteLength(params.requestBody || ''), ...params.headers };
    return new Promise(resolve => {
        makeS3Request({ authCredentials, bucket, ...params, headers }, (err, res) => resolve({ err, res }));
    });
}

function anonymousGet(key) {
    return new Promise(resolve => {
        makeS3Request({ method: 'GET', bucket, objectKey: key }, (err, res) => resolve({ err, res }));
    });
}

function assertError({ err, res }, statusCode, code) {
    assert(res, `expected a ${statusCode} ${code}, got ${err && err.message}`);
    assert.strictEqual(res.statusCode, statusCode);
    assert.strictEqual(err && err.code, code);
}

function assertOk({ err, res }) {
    assert(res, `expected a 200, got ${err && err.message}`);
    assert.strictEqual(res.statusCode, 200, err && err.code);
}

function canonicalUserAcl(id) {
    return (
        '<AccessControlPolicy>' +
        `<Owner><ID>${ownerId}</ID></Owner>` +
        '<AccessControlList><Grant>' +
        '<Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser">' +
        `<ID>${id}</ID></Grantee><Permission>READ</Permission>` +
        '</Grant></AccessControlList>' +
        '</AccessControlPolicy>'
    );
}

describe('grants to an id that is not a canonical id', () => {
    before(async () => {
        assertOk(await request({ method: 'PUT' }));
        assertOk(await request({ method: 'PUT', objectKey, requestBody: 'body' }));
    });

    after(async () => {
        const list = await request({ method: 'GET', queryObj: { uploads: '' } });
        const uploads = [...list.res.body.matchAll(/<Key>([^<]*)<\/Key><UploadId>([^<]*)<\/UploadId>/g)];
        for (const [, key, uploadId] of uploads) {
            await request({ method: 'DELETE', objectKey: key, queryObj: { uploadId } });
        }
        for (const key of [objectKey, 'copy']) {
            await request({ method: 'DELETE', objectKey: key });
        }
        await request({ method: 'DELETE' });
    });

    it('should return InvalidArgument on PutObjectAcl for the AllUsers group URI as ID', async () => {
        const result = await request({
            method: 'PUT',
            objectKey,
            queryObj: { acl: '' },
            requestBody: canonicalUserAcl(allUsers),
        });
        assertError(result, 400, 'InvalidArgument');
        assertError(await anonymousGet(objectKey), 403, 'AccessDenied');
    });

    it('should return InvalidArgument on CopyObject for the AllUsers group URI as id', async () => {
        const result = await request({
            method: 'PUT',
            objectKey: 'copy',
            headers: { 'x-amz-copy-source': `/${bucket}/${objectKey}`, 'x-amz-grant-read': `id=${allUsers}` },
        });
        assertError(result, 400, 'InvalidArgument');
        const head = await request({ method: 'HEAD', objectKey: 'copy' });
        assert.strictEqual(head.res.statusCode, 404);
    });

    it('should return InvalidArgument on CreateMultipartUpload for the AllUsers group URI as id', async () => {
        const result = await request({
            method: 'POST',
            objectKey: 'mpu',
            queryObj: { uploads: '' },
            headers: { 'x-amz-grant-read': `id=${allUsers}` },
        });
        assertError(result, 400, 'InvalidArgument');
    });

    it('should store a canonical id given in upper case in lower case on PutObjectAcl', async () => {
        const result = await request({
            method: 'PUT',
            objectKey,
            queryObj: { acl: '' },
            requestBody: canonicalUserAcl(otherId.toUpperCase()),
        });
        assertOk(result);
        const { res } = await request({ method: 'GET', objectKey, queryObj: { acl: '' } });
        assert(res.body.includes(`<ID>${otherId}</ID>`), res.body);
    });

    it('should store a canonical id given in upper case in lower case on CopyObject', async () => {
        const result = await request({
            method: 'PUT',
            objectKey: 'copy',
            headers: {
                'x-amz-copy-source': `/${bucket}/${objectKey}`,
                'x-amz-grant-read': `id=${otherId.toUpperCase()}`,
            },
        });
        assertOk(result);
        const { res } = await request({ method: 'GET', objectKey: 'copy', queryObj: { acl: '' } });
        assert(res.body.includes(`<ID>${otherId}</ID>`), res.body);
    });
});
