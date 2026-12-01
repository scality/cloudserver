const assert = require('assert');

const { bucketPut } = require('../../../lib/api/bucketPut');
const bucketPutACL = require('../../../lib/api/bucketPutACL');
const initiateMultipartUpload = require('../../../lib/api/initiateMultipartUpload');
const objectCopy = require('../../../lib/api/objectCopy');
const objectPut = require('../../../lib/api/objectPut');
const objectPutACL = require('../../../lib/api/objectPutACL');
const constants = require('../../../constants');
const metadata = require('../metadataswitch');
const DummyRequest = require('../DummyRequest');
const { cleanup, DummyRequestLogger, makeAuthInfo } = require('../helpers');

const log = new DummyRequestLogger();
const authInfo = makeAuthInfo('accessKey1');
const anonymousAuthInfo = makeAuthInfo(constants.publicId);
const namespace = 'default';
const bucketName = 'bucketname';
const objectKey = 'objectname';
const copyKey = 'copyname';
const validId = '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2bf';

const crashingGrants = {
    'no equal sign': 'x',
    'a trailing comma': `uri=${constants.publicId},`,
};

function bucketPutRequest() {
    return new DummyRequest({
        bucketName,
        namespace,
        headers: { host: `${bucketName}.s3.amazonaws.com` },
        url: '/',
    });
}

function objectPutRequest(key, headers = {}) {
    return new DummyRequest(
        {
            bucketName,
            namespace,
            objectKey: key,
            headers: { host: `${bucketName}.s3.amazonaws.com`, ...headers },
            url: `/${bucketName}/${key}`,
        },
        Buffer.from('body', 'utf8'),
    );
}

function aclRequest(headers, key) {
    return new DummyRequest({
        bucketName,
        namespace,
        objectKey: key,
        headers: { host: `${bucketName}.s3.amazonaws.com`, ...headers },
        url: key ? `/${bucketName}/${key}?acl` : '/?acl',
        query: { acl: '' },
    });
}

function assertNoObject(key, done) {
    metadata.getObjectMD(bucketName, key, {}, log, err => {
        assert(err && err.is.NoSuchKey, `expected no object ${key}, got ${err}`);
        done();
    });
}

describe('grant headers that are not type=identifier pairs', () => {
    beforeEach(done => {
        cleanup();
        bucketPut(authInfo, bucketPutRequest(), log, err => {
            if (err) {
                return done(err);
            }
            return objectPut(authInfo, objectPutRequest(objectKey), undefined, log, done);
        });
    });

    after(() => cleanup());

    function copyObject(headers, cb) {
        const request = new DummyRequest({
            bucketName,
            namespace,
            objectKey: copyKey,
            headers: { host: `${bucketName}.s3.amazonaws.com`, ...headers },
            url: `/${bucketName}/${copyKey}`,
            socket: {},
        });
        objectCopy(authInfo, request, bucketName, objectKey, undefined, log, cb);
    }

    function createMultipartUpload(headers, cb) {
        const request = {
            bucketName,
            namespace,
            objectKey,
            headers: { host: `${bucketName}.s3.amazonaws.com`, ...headers },
            url: `/${objectKey}?uploads`,
            socket: { remoteAddress: '1.1.1.1' },
            actionImplicitDenies: false,
        };
        initiateMultipartUpload(authInfo, request, log, cb);
    }

    Object.entries(crashingGrants).forEach(([name, value]) => {
        const headers = { 'x-amz-grant-read': value };

        it(`PutBucketAcl returns InvalidArgument for ${name} and keeps the ACL`, done => {
            bucketPutACL(authInfo, aclRequest(headers), log, err => {
                assert(err && err.is.InvalidArgument, `expected InvalidArgument, got ${err}`);
                metadata.getBucket(bucketName, log, (err, bucket) => {
                    assert.ifError(err);
                    assert.deepStrictEqual(bucket.getAcl().READ, []);
                    done();
                });
            });
        });

        it(`PutBucketAcl by an anonymous user on a missing bucket answers for ${name}`, done => {
            const request = aclRequest(headers);
            request.bucketName = 'nosuchbucket';
            bucketPutACL(anonymousAuthInfo, request, log, err => {
                assert(err && err.is.NoSuchBucket, `expected NoSuchBucket, got ${err}`);
                done();
            });
        });
    });

    Object.entries({ ...crashingGrants, 'two equal signs': `id=${validId}=x` }).forEach(([name, value]) => {
        const headers = { 'x-amz-grant-read': value };

        it(`CopyObject returns InvalidArgument for ${name} and stores nothing`, done => {
            copyObject(headers, err => {
                assert(err && err.is.InvalidArgument, `expected InvalidArgument, got ${err}`);
                assertNoObject(copyKey, done);
            });
        });

        it(`CreateMultipartUpload returns InvalidArgument for ${name}`, done => {
            createMultipartUpload(headers, err => {
                assert(err && err.is.InvalidArgument, `expected InvalidArgument, got ${err}`);
                done();
            });
        });
    });

    it('PutObject ignores an empty grant header', done => {
        objectPut(authInfo, objectPutRequest('emptygrant', { 'x-amz-grant-read': '' }), undefined, log, err => {
            assert.ifError(err);
            metadata.getObjectMD(bucketName, 'emptygrant', {}, log, (err, md) => {
                assert.ifError(err);
                assert.deepStrictEqual(md.acl.READ, []);
                done();
            });
        });
    });

    // An empty header is no ACL at all, so PutObjectAcl has nothing to apply.
    it('PutObjectAcl with only an empty grant header keeps the ACL', done => {
        objectPutACL(authInfo, aclRequest({ 'x-amz-grant-read': '' }, objectKey), log, err => {
            assert(err && err.is.MalformedXML, `expected MalformedXML, got ${err}`);
            metadata.getObjectMD(bucketName, objectKey, {}, log, (err, md) => {
                assert.ifError(err);
                assert.deepStrictEqual(md.acl.READ, []);
                done();
            });
        });
    });

    it('PutObject applies a grant with a quoted identifier', done => {
        const headers = { 'x-amz-grant-read': `uri="${constants.publicId}"` };
        objectPut(authInfo, objectPutRequest('quoted', headers), undefined, log, err => {
            assert.ifError(err);
            metadata.getObjectMD(bucketName, 'quoted', {}, log, (err, md) => {
                assert.ifError(err);
                assert.deepStrictEqual(md.acl.READ, [constants.publicId]);
                done();
            });
        });
    });

    it('CopyObject stores a canonical id given in upper case in lower case', done => {
        copyObject({ 'x-amz-grant-read': `id=${validId.toUpperCase()}` }, err => {
            assert.ifError(err);
            metadata.getObjectMD(bucketName, copyKey, {}, log, (err, md) => {
                assert.ifError(err);
                assert.deepStrictEqual(md.acl.READ, [validId]);
                done();
            });
        });
    });
});
