const assert = require('assert');

const { bucketPut } = require('../../../lib/api/bucketPut');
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
const ownerId = authInfo.getCanonicalID();
const otherId = '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2bf';
const namespace = 'default';
const bucketName = 'bucketname';
const objectKey = 'objectname';

function canonicalUserGrant(id) {
    return (
        '<Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser">' +
        `<ID>${id}</ID></Grantee><Permission>READ</Permission></Grant>`
    );
}

function canonicalUserAcl(...grants) {
    return (
        '<AccessControlPolicy>' +
        `<Owner><ID>${ownerId}</ID></Owner>` +
        `<AccessControlList>${grants.join('')}</AccessControlList>` +
        '</AccessControlPolicy>'
    );
}

function putObjectAcl(body, cb) {
    const request = new DummyRequest({
        bucketName,
        namespace,
        objectKey,
        headers: { host: `${bucketName}.s3.amazonaws.com` },
        url: `/${bucketName}/${objectKey}?acl`,
        query: { acl: '' },
        post: body,
    });
    objectPutACL(authInfo, request, log, cb);
}

function getReadAcl(cb) {
    metadata.getObjectMD(bucketName, objectKey, {}, log, (err, md) => cb(err, md && md.acl.READ));
}

describe('grants to an id that is not a canonical id', () => {
    beforeEach(done => {
        cleanup();
        const bucketRequest = new DummyRequest({
            bucketName,
            namespace,
            headers: { host: `${bucketName}.s3.amazonaws.com` },
            url: '/',
        });
        const objectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey,
                headers: { host: `${bucketName}.s3.amazonaws.com` },
                url: `/${bucketName}/${objectKey}`,
            },
            Buffer.from('body', 'utf8'),
        );
        bucketPut(authInfo, bucketRequest, log, err => {
            if (err) {
                return done(err);
            }
            return objectPut(authInfo, objectRequest, undefined, log, done);
        });
    });

    after(() => cleanup());

    it('PutObjectAcl returns InvalidArgument for the AllUsers group URI as ID and keeps the ACL', done => {
        putObjectAcl(canonicalUserAcl(canonicalUserGrant(constants.publicId)), err => {
            assert(err && err.is.InvalidArgument, `expected InvalidArgument, got ${err}`);
            getReadAcl((err, readAcl) => {
                assert.ifError(err);
                assert.deepStrictEqual(readAcl, []);
                done();
            });
        });
    });

    const allUsersHeader = { 'x-amz-grant-read': `id=${constants.publicId}` };

    it('CopyObject returns InvalidArgument for the AllUsers group URI as id and stores nothing', done => {
        const request = new DummyRequest({
            bucketName,
            namespace,
            objectKey: 'copyname',
            headers: { host: `${bucketName}.s3.amazonaws.com`, ...allUsersHeader },
            url: `/${bucketName}/copyname`,
            socket: {},
        });
        objectCopy(authInfo, request, bucketName, objectKey, undefined, log, err => {
            assert(err && err.is.InvalidArgument, `expected InvalidArgument, got ${err}`);
            metadata.getObjectMD(bucketName, 'copyname', {}, log, err => {
                assert(err && err.is.NoSuchKey, `expected no copy, got ${err}`);
                done();
            });
        });
    });

    it('CreateMultipartUpload returns InvalidArgument for the AllUsers group URI as id', done => {
        const request = {
            bucketName,
            namespace,
            objectKey,
            headers: { host: `${bucketName}.s3.amazonaws.com`, ...allUsersHeader },
            url: `/${objectKey}?uploads`,
            socket: { remoteAddress: '1.1.1.1' },
            actionImplicitDenies: false,
        };
        initiateMultipartUpload(authInfo, request, log, err => {
            assert(err && err.is.InvalidArgument, `expected InvalidArgument, got ${err}`);
            done();
        });
    });

    it('CopyObject stores a canonical id given in upper case in lower case', done => {
        const grantHeader = { 'x-amz-grant-read': `id=${otherId.toUpperCase()}` };
        const request = new DummyRequest({
            bucketName,
            namespace,
            objectKey: 'copyname',
            headers: { host: `${bucketName}.s3.amazonaws.com`, ...grantHeader },
            url: `/${bucketName}/copyname`,
            socket: {},
        });
        objectCopy(authInfo, request, bucketName, objectKey, undefined, log, err => {
            assert.ifError(err);
            metadata.getObjectMD(bucketName, 'copyname', {}, log, (err, md) => {
                assert.ifError(err);
                assert.deepStrictEqual(md.acl.READ, [otherId]);
                done();
            });
        });
    });

    it('PutObjectAcl stores a canonical id given in upper case in lower case', done => {
        putObjectAcl(canonicalUserAcl(canonicalUserGrant(otherId.toUpperCase())), err => {
            assert.ifError(err);
            getReadAcl((err, readAcl) => {
                assert.ifError(err);
                assert.deepStrictEqual(readAcl, [otherId]);
                done();
            });
        });
    });
});
