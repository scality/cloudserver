const assert = require('assert');
const async = require('async');
const crypto = require('crypto');
const moment = require('moment');
const { errors, s3middleware, storage, versioning } = require('@scality/arsenal');
const sinon = require('sinon');

const { bucketPut } = require('../../../lib/api/bucketPut');
const bucketPutObjectLock = require('../../../lib/api/bucketPutObjectLock');
const bucketPutACL = require('../../../lib/api/bucketPutACL');
const bucketPutVersioning = require('../../../lib/api/bucketPutVersioning');
const bucketPutPolicy = require('../../../lib/api/bucketPutPolicy');
const { parseTagFromQuery } = s3middleware.tagging;
const { cleanup, DummyRequestLogger, makeAuthInfo, versioningTestUtils } = require('../helpers');
const metadata = require('../metadataswitch');
const { data } = require('../../../lib/data/wrapper');
const objectPut = require('../../../lib/api/objectPut');
const { objectDelete } = require('../../../lib/api/objectDelete');
const { objectLockTestUtils } = require('../helpers');
const DummyRequest = require('../DummyRequest');
const { lastModifiedHeader, maximumAllowedUploadSize, objectLocationConstraintHeader } = require('../../../constants');
const mpuUtils = require('../utils/mpuUtils');
const { fakeMetadataArchive } = require('../../functional/aws-node-sdk/test/utils/init');
const { config } = require('../../../lib/Config');
const inMemoryKms = require('../../../lib/kms/in_memory/backend').backend;

const { LOCATION_NAME_CRR } = require('../../constants');

const { ds } = storage.data.inMemory.datastore;

const any = sinon.match.any;

const log = new DummyRequestLogger();
const canonicalID = 'accessKey1';
const authInfo = makeAuthInfo(canonicalID);
const namespace = 'default';
const bucketName = 'bucketname';
const postBody = Buffer.from('I am a body', 'utf8');
const correctMD5 = 'be747eb4b75517bf6b3cf7c5fbb62f3a';
const mockDate = new Date(2050, 10, 12);
const testPutBucketRequest = new DummyRequest({
    bucketName,
    namespace,
    headers: { host: `${bucketName}.s3.amazonaws.com` },
    url: '/',
});
const testPutBucketRequestLock = new DummyRequest({
    bucketName,
    namespace,
    headers: {
        'host': `${bucketName}.s3.amazonaws.com`,
        'x-amz-bucket-object-lock-enabled': 'true',
    },
    url: '/',
});

const originalputObjectMD = metadata.putObjectMD;
const objectName = 'objectName';

let testPutObjectRequest;
const enableVersioningRequest = versioningTestUtils.createBucketPutVersioningReq(bucketName, 'Enabled');
const suspendVersioningRequest = versioningTestUtils.createBucketPutVersioningReq(bucketName, 'Suspended');

function testAuth(bucketOwner, authUser, bucketPutReq, log, cb) {
    bucketPut(bucketOwner, bucketPutReq, log, () => {
        bucketPutACL(bucketOwner, testPutBucketRequest, log, err => {
            assert.strictEqual(err, undefined);
            objectPut(authUser, testPutObjectRequest, undefined, log, (err, resHeaders) => {
                assert.strictEqual(err, null);
                assert.strictEqual(resHeaders.ETag, `"${correctMD5}"`);
                cb();
            });
        });
    });
}

describe('parseTagFromQuery', () => {
    const invalidArgument = { status: 'InvalidArgument', statusCode: 400 };
    const invalidTag = { status: 'InvalidTag', statusCode: 400 };
    const allowedChar = '+- =._:/';
    const tests = [
        { tagging: 'key1=value1', result: { key1: 'value1' } },
        { tagging: `key1=${encodeURIComponent(allowedChar)}`, result: { key1: allowedChar } },
        { tagging: 'key1=value1=value2', error: invalidArgument },
        { tagging: '=value1', error: invalidArgument },
        { tagging: 'key1%=value1', error: invalidArgument },
        { tagging: `${'w'.repeat(129)}=value1`, error: invalidTag },
        { tagging: `key1=${'w'.repeat(257)}`, error: invalidTag },
        { tagging: `${'w'.repeat(129)}=value1`, error: invalidTag },
        { tagging: `key1=${'w'.repeat(257)}`, error: invalidTag },
    ];
    tests.forEach(test => {
        const behavior = test.error ? 'fail' : 'pass';
        it(`should ${behavior} if tag set: "${test.tagging}"`, done => {
            const result = parseTagFromQuery(test.tagging);
            if (test.error) {
                assert(result.is[test.error.status]);
                assert.strictEqual(result.code, test.error.statusCode);
            } else {
                assert.deepStrictEqual(result, test.result);
            }
            done();
        });
    });
});

describe('objectPut API', () => {
    const dataClient = data.client;
    const prevDataImplName = data.implName;

    beforeEach(() => {
        cleanup();
        sinon.spy(metadata, 'putObjectMD');
        testPutObjectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: { host: `${bucketName}.s3.amazonaws.com` },
                url: '/',
            },
            postBody,
        );
    });

    afterEach(() => {
        sinon.restore();
        metadata.putObjectMD = originalputObjectMD;
    });

    it('should return an error if the bucket does not exist', done => {
        objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
            assert.strictEqual(err.is.NoSuchBucket, true);
            done();
        });
    });

    it('should return an error if user is not authorized', done => {
        const putAuthInfo = makeAuthInfo('accessKey2');
        bucketPut(putAuthInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                assert.strictEqual(err.is.AccessDenied, true);
                done();
            });
        });
    });

    it('should return error if the upload size exceeds the maximum size of a single PUT request', done => {
        testPutObjectRequest.parsedContentLength = maximumAllowedUploadSize + 1;
        bucketPut(authInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                assert.strictEqual(err.is.EntityTooLarge, true);
                done();
            });
        });
    });

    it('should return the KMS error when the KMS fails to create the bucket key', done => {
        sinon.stub(inMemoryKms, 'createBucketKey').callsFake((bucket, log, cb) => cb(errors.InternalError));
        testPutObjectRequest.headers['x-amz-server-side-encryption'] = 'aws:kms';
        bucketPut(authInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                assert.strictEqual(err.message, 'InternalError');
                done();
            });
        });
    });

    it('should return the error of invalid encryption headers', done => {
        testPutObjectRequest.headers['x-amz-server-side-encryption'] = 'AES256';
        testPutObjectRequest.headers['x-amz-server-side-encryption-aws-kms-key-id'] = 'some-key-id';
        bucketPut(authInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                assert.strictEqual(err.message, 'InvalidArgument');
                assert.strictEqual(
                    err.description,
                    'a KMSMasterKeyID is not applicable if the default sse algorithm is not aws:kms',
                );
                done();
            });
        });
    });

    it('should put object if user has FULL_CONTROL grant on bucket', done => {
        const bucketOwner = makeAuthInfo('accessKey2');
        const authUser = makeAuthInfo('accessKey3');
        testPutBucketRequest.headers['x-amz-grant-full-control'] = `id=${authUser.getCanonicalID()}`;
        testAuth(bucketOwner, authUser, testPutBucketRequest, log, done);
    });

    it('should put object if user has WRITE grant on bucket', done => {
        const bucketOwner = makeAuthInfo('accessKey2');
        const authUser = makeAuthInfo('accessKey3');
        testPutBucketRequest.headers['x-amz-grant-write'] = `id=${authUser.getCanonicalID()}`;

        testAuth(bucketOwner, authUser, testPutBucketRequest, log, done);
    });

    it('should put object in bucket with public-read-write acl', done => {
        const bucketOwner = makeAuthInfo('accessKey2');
        const authUser = makeAuthInfo('accessKey3');
        testPutBucketRequest.headers['x-amz-acl'] = 'public-read-write';

        testAuth(bucketOwner, authUser, testPutBucketRequest, log, done);
    });

    it('should successfully put an object', done => {
        const testPutObjectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {},
                url: `/${bucketName}/${objectName}`,
                calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
            },
            postBody,
        );

        bucketPut(authInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, (err, resHeaders) => {
                assert.strictEqual(resHeaders.ETag, `"${correctMD5}"`);
                metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                    assert(md);
                    assert.strictEqual(md['content-md5'], correctMD5);
                    done();
                });
            });
        });
    });

    const mockModes = ['GOVERNANCE', 'COMPLIANCE'];
    mockModes.forEach(mockMode => {
        it(`should put an object with valid date & ${mockMode} mode`, done => {
            const testPutObjectRequest = new DummyRequest(
                {
                    bucketName,
                    namespace,
                    objectKey: objectName,
                    headers: {
                        'x-amz-object-lock-retain-until-date': mockDate,
                        'x-amz-object-lock-mode': mockMode,
                    },
                    url: `/${bucketName}/${objectName}`,
                    calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
                },
                postBody,
            );
            bucketPut(authInfo, testPutBucketRequestLock, log, () => {
                objectPut(authInfo, testPutObjectRequest, undefined, log, (err, headers) => {
                    assert.ifError(err);
                    assert.strictEqual(headers.ETag, `"${correctMD5}"`);
                    metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                        const mode = md.retentionMode;
                        const retainUntilDate = md.retentionDate;
                        assert.ifError(err);
                        assert(md);
                        assert.strictEqual(mode, mockMode);
                        assert.strictEqual(retainUntilDate, mockDate);
                        done();
                    });
                });
            });
        });
    });

    const testObjectLockConfigs = [
        {
            testMode: 'COMPLIANCE',
            val: 30,
            type: 'Days',
        },
        {
            testMode: 'GOVERNANCE',
            val: 5,
            type: 'Years',
        },
    ];
    testObjectLockConfigs.forEach(lockConfig => {
        const { testMode, type, val } = lockConfig;
        it(
            'should put an object with default retention if object does not ' +
                'have retention configuration but bucket has',
            done => {
                const testPutObjectRequest = new DummyRequest(
                    {
                        bucketName,
                        namespace,
                        objectKey: objectName,
                        headers: {},
                        url: `/${bucketName}/${objectName}`,
                        calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
                    },
                    postBody,
                );

                const testObjLockRequest = {
                    bucketName,
                    headers: { host: `${bucketName}.s3.amazonaws.com` },
                    post: objectLockTestUtils.generateXml(testMode, val, type),
                };

                bucketPut(authInfo, testPutBucketRequestLock, log, () => {
                    bucketPutObjectLock(authInfo, testObjLockRequest, log, () => {
                        objectPut(authInfo, testPutObjectRequest, undefined, log, (err, headers) => {
                            assert.ifError(err);
                            assert.strictEqual(headers.ETag, `"${correctMD5}"`);
                            metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                                assert.ifError(err);

                                const mode = md.retentionMode;
                                assert.strictEqual(mode, testMode);

                                const retainDate = moment(md.retentionDate);
                                const days = type === 'Days' ? val : val * 365;
                                const { scaledMsPerDay } = config.getTimeOptions();
                                const date = moment().add(days * scaledMsPerDay, 'ms');
                                const dateDiff = retainDate.diff(date, 'ms');
                                assert.ok(dateDiff < 10);

                                done();
                            });
                        });
                    });
                });
            },
        );
    });

    it('should not apply the bucket default retention when restoring an object without retention', done => {
        const testObjLockRequest = {
            bucketName,
            headers: { host: `${bucketName}.s3.amazonaws.com` },
            post: objectLockTestUtils.generateXml('COMPLIANCE', 30, 'Days'),
        };
        const archiveRestoreRequested = {
            archiveInfo: { foo: 0, bar: 'stuff' },
            restoreRequestedAt: new Date().toString(),
            restoreRequestedDays: 5,
        };
        let versionId;

        async.series(
            [
                next => bucketPut(authInfo, testPutBucketRequestLock, log, next),
                next =>
                    objectPut(authInfo, testPutObjectRequest, undefined, log, (err, headers) => {
                        versionId = headers?.['x-amz-version-id'];
                        next(err);
                    }),
                next => bucketPutObjectLock(authInfo, testObjLockRequest, log, next),
                next => fakeMetadataArchive(bucketName, objectName, versionId, archiveRestoreRequested, next),
                next => {
                    const restoreRequest = new DummyRequest(
                        {
                            bucketName,
                            namespace,
                            objectKey: objectName,
                            headers: {
                                'host': `${bucketName}.s3.amazonaws.com`,
                                'x-scal-s3-version-id': versionId,
                            },
                            url: '/',
                        },
                        postBody,
                    );
                    objectPut(authInfo, restoreRequest, undefined, log, (err, headers) => {
                        assert.ifError(err);
                        assert.strictEqual(headers['x-amz-version-id'], versionId);
                        next();
                    });
                },
                next =>
                    metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                        assert.ifError(err);
                        assert(md.archive.restoreCompletedAt);
                        assert.strictEqual(md.retentionMode, undefined);
                        assert.strictEqual(md.retentionDate, undefined);
                        next();
                    }),
            ],
            done,
        );
    });

    it('should ignore object lock headers when restoring an object', done => {
        const archiveRestoreRequested = {
            archiveInfo: { foo: 0, bar: 'stuff' },
            restoreRequestedAt: new Date().toString(),
            restoreRequestedDays: 5,
        };
        let versionId;

        async.series(
            [
                next => bucketPut(authInfo, testPutBucketRequestLock, log, next),
                next =>
                    objectPut(authInfo, testPutObjectRequest, undefined, log, (err, headers) => {
                        versionId = headers?.['x-amz-version-id'];
                        next(err);
                    }),
                next => fakeMetadataArchive(bucketName, objectName, versionId, archiveRestoreRequested, next),
                next => {
                    const restoreRequest = new DummyRequest(
                        {
                            bucketName,
                            namespace,
                            objectKey: objectName,
                            headers: {
                                'host': `${bucketName}.s3.amazonaws.com`,
                                'x-scal-s3-version-id': versionId,
                                'x-amz-object-lock-mode': 'GOVERNANCE',
                                'x-amz-object-lock-retain-until-date': moment().add(1, 'days').toISOString(),
                                'x-amz-object-lock-legal-hold': 'ON',
                            },
                            url: '/',
                        },
                        postBody,
                    );
                    objectPut(authInfo, restoreRequest, undefined, log, (err, headers) => {
                        assert.ifError(err);
                        assert.strictEqual(headers['x-amz-version-id'], versionId);
                        next();
                    });
                },
                next =>
                    metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                        assert.ifError(err);
                        assert(md.archive.restoreCompletedAt);
                        assert.strictEqual(md.retentionMode, undefined);
                        assert.strictEqual(md.retentionDate, undefined);
                        assert(!md.legalHold);
                        next();
                    }),
            ],
            done,
        );
    });

    it('should ignore ACL headers when restoring an object', done => {
        const putRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: { 'x-amz-acl': 'public-read' },
                url: `/${bucketName}/${objectName}`,
            },
            postBody,
        );
        const archiveRestoreRequested = {
            archiveInfo: { foo: 0, bar: 'stuff' },
            restoreRequestedAt: new Date().toString(),
            restoreRequestedDays: 5,
        };
        let versionId;
        let originalAcl;

        async.series(
            [
                next => bucketPut(authInfo, testPutBucketRequestLock, log, next),
                next =>
                    objectPut(authInfo, putRequest, undefined, log, (err, headers) => {
                        versionId = headers?.['x-amz-version-id'];
                        next(err);
                    }),
                next =>
                    metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                        originalAcl = md?.acl;
                        next(err);
                    }),
                next => fakeMetadataArchive(bucketName, objectName, versionId, archiveRestoreRequested, next),
                next => {
                    const restoreRequest = new DummyRequest(
                        {
                            bucketName,
                            namespace,
                            objectKey: objectName,
                            headers: {
                                'host': `${bucketName}.s3.amazonaws.com`,
                                'x-scal-s3-version-id': versionId,
                                'x-amz-acl': 'public-read-write',
                                'x-amz-grant-full-control': 'uri=http://acs.amazonaws.com/groups/global/AllUsers',
                            },
                            url: '/',
                        },
                        postBody,
                    );
                    objectPut(authInfo, restoreRequest, undefined, log, (err, headers) => {
                        assert.ifError(err);
                        assert.strictEqual(headers['x-amz-version-id'], versionId);
                        next();
                    });
                },
                next =>
                    metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                        assert.ifError(err);
                        assert(md.archive.restoreCompletedAt);
                        assert.strictEqual(originalAcl.Canned, 'public-read');
                        assert.deepStrictEqual(md.acl, originalAcl);
                        next();
                    }),
            ],
            done,
        );
    });

    [
        { sent: 'gzip,aws-chunked', stored: 'gzip' },
        { sent: 'aws-chunked,gzip', stored: 'gzip' },
        { sent: 'aws-chunked', stored: '' },
    ].forEach(({ sent, stored }) => {
        it(`should store Content-Encoding "${sent}" as "${stored}"`, done => {
            const testPutObjectRequest = new DummyRequest(
                {
                    bucketName,
                    namespace,
                    objectKey: objectName,
                    headers: { 'content-encoding': sent },
                    url: `/${bucketName}/${objectName}`,
                    calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
                },
                postBody,
            );

            bucketPut(authInfo, testPutBucketRequest, log, () => {
                objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                    assert.ifError(err);
                    metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                        assert.ifError(err);
                        assert.strictEqual(md['content-encoding'], stored);
                        done();
                    });
                });
            });
        });
    });

    it('should successfully put an object with legal hold ON', done => {
        const request = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {
                    'x-amz-object-lock-legal-hold': 'ON',
                },
                url: `/${bucketName}/${objectName}`,
                calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
            },
            postBody,
        );

        bucketPut(authInfo, testPutBucketRequestLock, log, () => {
            objectPut(authInfo, request, undefined, log, (err, headers) => {
                assert.ifError(err);
                assert.strictEqual(headers.ETag, `"${correctMD5}"`);
                metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                    assert.ifError(err);
                    assert.strictEqual(md.legalHold, true);
                    done();
                });
            });
        });
    });

    it('should successfully put an object with legal hold OFF', done => {
        const request = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {
                    'x-amz-object-lock-legal-hold': 'OFF',
                },
                url: `/${bucketName}/${objectName}`,
                calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
            },
            postBody,
        );

        bucketPut(authInfo, testPutBucketRequestLock, log, () => {
            objectPut(authInfo, request, undefined, log, (err, headers) => {
                assert.ifError(err);
                assert.strictEqual(headers.ETag, `"${correctMD5}"`);
                metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                    assert.ifError(err);
                    assert(md);
                    assert.strictEqual(md.legalHold, false);
                    done();
                });
            });
        });
    });

    it('should successfully put an object with user metadata', done => {
        const testPutObjectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {
                    // Note that Node will collapse common headers into one
                    // (e.g. "x-amz-meta-test: hi" and "x-amz-meta-test:
                    // there" becomes "x-amz-meta-test: hi, there")
                    // Here we are not going through an actual http
                    // request so will not collapse properly.
                    'x-amz-meta-test': 'some metadata',
                    'x-amz-meta-test2': 'some more metadata',
                    'x-amz-meta-test3': 'even more metadata',
                },
                url: `/${bucketName}/${objectName}`,
                calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
            },
            postBody,
        );

        bucketPut(authInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, (err, resHeaders) => {
                assert.strictEqual(resHeaders.ETag, `"${correctMD5}"`);
                metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                    assert(md);
                    assert.strictEqual(md['x-amz-meta-test'], 'some metadata');
                    assert.strictEqual(md['x-amz-meta-test2'], 'some more metadata');
                    assert.strictEqual(md['x-amz-meta-test3'], 'even more metadata');
                    done();
                });
            });
        });
    });

    [
        { desc: 'with', contentLanguage: 'en-US' },
        { desc: 'without', contentLanguage: undefined },
    ].forEach(({ desc, contentLanguage }) => {
        it(`should store the Content-Language of an object put ${desc} it`, done => {
            const headers = {};
            if (contentLanguage) {
                headers['content-language'] = contentLanguage;
            }
            const testPutObjectRequest = new DummyRequest(
                {
                    bucketName,
                    namespace,
                    objectKey: objectName,
                    headers,
                    url: `/${bucketName}/${objectName}`,
                    calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
                },
                postBody,
            );

            bucketPut(authInfo, testPutBucketRequest, log, () => {
                objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                    assert.ifError(err);
                    metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                        assert.ifError(err);
                        assert.strictEqual(md['content-language'], contentLanguage);
                        done();
                    });
                });
            });
        });
    });

    it('If testingMode=true and the last-modified header is given, should set last-modified accordingly', done => {
        const imposedLastModified = '2024-07-19';
        const testPutObjectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {
                    [lastModifiedHeader]: imposedLastModified,
                },
                url: `/${bucketName}/${objectName}`,
                calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
            },
            postBody,
        );

        bucketPut(authInfo, testPutBucketRequest, log, () => {
            config.testingMode = true;
            objectPut(authInfo, testPutObjectRequest, undefined, log, (err, resHeaders) => {
                assert.strictEqual(resHeaders.ETag, `"${correctMD5}"`);
                metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                    assert(md);

                    const lastModified = md['last-modified'];
                    const lastModifiedDate = lastModified.split('T')[0];
                    // last-modified date should be the one set by the last-modified header
                    assert.strictEqual(lastModifiedDate, imposedLastModified);

                    // The header should be removed after being treated.
                    assert(md[lastModifiedHeader] === undefined);

                    config.testingMode = false;
                    done();
                });
            });
        });
    });

    it('should not take into acccount the last-modified header when testingMode=false', done => {
        const imposedLastModified = '2024-07-19';

        const testPutObjectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {
                    'x-amz-meta-x-scal-last-modified': imposedLastModified,
                },
                url: `/${bucketName}/${objectName}`,
                calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
            },
            postBody,
        );

        bucketPut(authInfo, testPutBucketRequest, log, () => {
            config.testingMode = false;
            objectPut(authInfo, testPutObjectRequest, undefined, log, (err, resHeaders) => {
                assert.strictEqual(resHeaders.ETag, `"${correctMD5}"`);
                metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                    assert(md);
                    assert.strictEqual(md['x-amz-meta-x-scal-last-modified'], imposedLastModified);
                    const lastModified = md['last-modified'];
                    const lastModifiedDate = lastModified.split('T')[0];
                    const currentTs = new Date().toJSON();
                    const currentDate = currentTs.split('T')[0];
                    assert.strictEqual(lastModifiedDate, currentDate);
                    done();
                });
            });
        });
    });

    it('should put an object with user metadata but no data', done => {
        const postBody = '';
        const correctMD5 = 'd41d8cd98f00b204e9800998ecf8427e';
        const testPutObjectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {
                    'content-length': '0',
                    'x-amz-meta-test': 'some metadata',
                    'x-amz-meta-test2': 'some more metadata',
                    'x-amz-meta-test3': 'even more metadata',
                },
                parsedContentLength: 0,
                url: `/${bucketName}/${objectName}`,
                calculatedHash: 'd41d8cd98f00b204e9800998ecf8427e',
            },
            postBody,
        );

        bucketPut(authInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, (err, resHeaders) => {
                assert.strictEqual(resHeaders.ETag, `"${correctMD5}"`);
                assert.deepStrictEqual(ds, []);
                metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                    assert(md);
                    assert.strictEqual(md.location, null);
                    assert.strictEqual(md['x-amz-meta-test'], 'some metadata');
                    assert.strictEqual(md['x-amz-meta-test2'], 'some more metadata');
                    assert.strictEqual(md['x-amz-meta-test3'], 'even more metadata');
                    done();
                });
            });
        });
    });

    it('should not leave orphans in data when overwriting an object', done => {
        const testPutObjectRequest2 = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {},
                url: `/${bucketName}/${objectName}`,
            },
            Buffer.from('I am another body', 'utf8'),
        );

        bucketPut(authInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, () => {
                objectPut(authInfo, testPutObjectRequest2, undefined, log, () => {
                    // orphan objects don't get deleted
                    // until the next tick
                    // in memory
                    setImmediate(() => {
                        // Data store starts at index 1
                        assert.strictEqual(ds[0], undefined);
                        assert.strictEqual(ds[1], undefined);
                        assert.deepStrictEqual(ds[2].value, Buffer.from('I am another body', 'utf8'));
                        done();
                    });
                });
            });
        });
    });

    it('should not leave orphans in data when overwriting an multipart upload object', done => {
        bucketPut(authInfo, testPutBucketRequest, log, () => {
            mpuUtils.createMPU(namespace, bucketName, objectName, log, (err, testUploadId) => {
                objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                    assert.ifError(err);
                    sinon.assert.calledWith(
                        metadata.putObjectMD,
                        any,
                        any,
                        any,
                        sinon.match({ oldReplayId: testUploadId }),
                        any,
                        any,
                    );
                    done();
                });
            });
        });
    });

    it('should not put object with retention configuration if object lock is not enabled on the bucket', done => {
        const testPutObjectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {
                    'x-amz-object-lock-retain-until-date': mockDate,
                    'x-amz-object-lock-mode': 'GOVERNANCE',
                },
                url: `/${bucketName}/${objectName}`,
                calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
            },
            postBody,
        );

        bucketPut(authInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                assert.strictEqual(err.is.InvalidRequest, true);
                assert.strictEqual(err.description, 'Bucket is missing ObjectLockConfiguration');
                done();
            });
        });
    });

    it('should forward a 400 back to client on metadata 408 response', () => {
        data.switch(
            new storage.data.MultipleBackendGateway(
                {
                    'us-east-1': dataClient,
                    'us-east-2': dataClient,
                },
                metadata,
                data.locStorageCheckFn,
            ),
        );
        data.implName = 'multipleBackends';

        const originalPut = data.client.put;
        data.client.put = (hashedStream, valueSize, keyContext, backendInfo, log, cb) => cb({ httpCode: 408 });
        bucketPut(authInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                assert.strictEqual(err.code, 400);
                data.client.put = originalPut;
                data.switch(dataClient);
                data.implName = prevDataImplName;
            });
        });
    });

    it('should forward a 503 to the client for 4xx != 408', () => {
        data.switch(
            new storage.data.MultipleBackendGateway(
                {
                    'us-east-1': dataClient,
                    'us-east-2': dataClient,
                },
                metadata,
                data.locStorageCheckFn,
            ),
        );
        data.implName = 'multipleBackends';

        const originalPut = data.client.put;
        data.client.put = (hashedStream, valueSize, keyContext, backendInfo, log, cb) => cb({ httpCode: 412 });

        bucketPut(authInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                assert.strictEqual(err.code, 503);
                data.client.put = originalPut;
                data.switch(dataClient);
                data.implName = prevDataImplName;
            });
        });
    });

    it('should not put object with storage-class header not equal to STANDARD', done => {
        const testPutObjectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {
                    'x-amz-storage-class': 'COLD',
                },
                url: `/${bucketName}/${objectName}`,
                calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
            },
            postBody,
        );

        bucketPut(authInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                assert.strictEqual(err.is.InvalidStorageClass, true);
                done();
            });
        });
    });

    it('should pass overheadField to metadata.putObjectMD for a non-versioned request', done => {
        const testPutObjectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {},
                url: `/${bucketName}/${objectName}`,
                contentMD5: correctMD5,
            },
            postBody,
        );

        bucketPut(authInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                assert.ifError(err);
                sinon.assert.calledWith(
                    metadata.putObjectMD.lastCall,
                    bucketName,
                    objectName,
                    any,
                    sinon.match({ overheadField: sinon.match.array }),
                    any,
                    any,
                );
                done();
            });
        });
    });

    it('should pass overheadField to metadata.putObjectMD for a versioned request', done => {
        const testPutObjectRequest = versioningTestUtils.createPutObjectRequest(
            bucketName,
            objectName,
            Buffer.from('I am another body', 'utf8'),
        );
        bucketPut(authInfo, testPutBucketRequest, log, () => {
            bucketPutVersioning(authInfo, enableVersioningRequest, log, () => {
                objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                    assert.ifError(err);
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        bucketName,
                        objectName,
                        any,
                        sinon.match({ overheadField: sinon.match.array }),
                        any,
                        any,
                    );
                    done();
                });
            });
        });
    });

    it('should pass overheadField to metadata.putObjectMD for a version-suspended request', done => {
        const testPutObjectRequest = versioningTestUtils.createPutObjectRequest(
            bucketName,
            objectName,
            Buffer.from('I am another body', 'utf8'),
        );
        bucketPut(authInfo, testPutBucketRequest, log, () => {
            bucketPutVersioning(authInfo, suspendVersioningRequest, log, () => {
                objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                    assert.ifError(err);
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        bucketName,
                        objectName,
                        any,
                        sinon.match({ overheadField: sinon.match.array }),
                        any,
                        any,
                    );
                    done();
                });
            });
        });
    });

    it('should not pass needOplogUpdate when writing new object', done => {
        async.series(
            [
                next => bucketPut(authInfo, testPutBucketRequest, log, next),
                next => objectPut(authInfo, testPutObjectRequest, undefined, log, next),
                async () => {
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        bucketName,
                        objectName,
                        any,
                        sinon.match({
                            needOplogUpdate: undefined,
                            originOp: undefined,
                        }),
                        any,
                        any,
                    );
                },
            ],
            done,
        );
    });

    it('should not pass needOplogUpdate when replacing object', done => {
        async.series(
            [
                next => bucketPut(authInfo, testPutBucketRequest, log, next),
                next => objectPut(authInfo, testPutObjectRequest, undefined, log, next),
                next => objectPut(authInfo, testPutObjectRequest, undefined, log, next),
                async () => {
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        bucketName,
                        objectName,
                        any,
                        sinon.match({
                            needOplogUpdate: undefined,
                            originOp: undefined,
                        }),
                        any,
                        any,
                    );
                },
            ],
            done,
        );
    });

    it('should pass needOplogUpdate to metadata when replacing archived object', done => {
        const archived = {
            archiveInfo: { foo: 0, bar: 'stuff' },
        };

        async.series(
            [
                next => bucketPut(authInfo, testPutBucketRequest, log, next),
                next => objectPut(authInfo, testPutObjectRequest, undefined, log, next),
                next => fakeMetadataArchive(bucketName, objectName, undefined, archived, next),
                next => objectPut(authInfo, testPutObjectRequest, undefined, log, next),
                async () => {
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        bucketName,
                        objectName,
                        any,
                        sinon.match({
                            needOplogUpdate: true,
                            originOp: 's3:ReplaceArchivedObject',
                        }),
                        any,
                        any,
                    );
                },
            ],
            done,
        );
    });

    it('should pass needOplogUpdate to metadata when replacing archived object in version suspended bucket', done => {
        const archived = {
            archiveInfo: { foo: 0, bar: 'stuff' },
        };

        async.series(
            [
                next => bucketPut(authInfo, testPutBucketRequest, log, next),
                next => bucketPutVersioning(authInfo, suspendVersioningRequest, log, next),
                next => objectPut(authInfo, testPutObjectRequest, undefined, log, next),
                next => fakeMetadataArchive(bucketName, objectName, undefined, archived, next),
                next => objectPut(authInfo, testPutObjectRequest, undefined, log, next),
                async () => {
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        bucketName,
                        objectName,
                        any,
                        sinon.match({
                            needOplogUpdate: true,
                            originOp: 's3:ReplaceArchivedObject',
                        }),
                        any,
                        any,
                    );
                },
            ],
            done,
        );
    });

    it('should not set bucketOwnerId if requester owns the bucket', done => {
        const testPutObjectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {},
                url: `/${bucketName}/${objectName}`,
                calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
            },
            postBody,
        );

        bucketPut(authInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                assert.ifError(err);
                sinon.assert.calledWith(
                    metadata.putObjectMD.lastCall,
                    bucketName,
                    objectName,
                    sinon.match({ bucketOwnerId: sinon.match.typeOf('undefined') }),
                    any,
                    any,
                    any,
                );
                done();
            });
        });
    });

    it('should set bucketOwnerId if requester does not own the bucket', done => {
        const authInfo2 = makeAuthInfo('accessKey2');

        const testPutObjectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {},
                url: `/${bucketName}/${objectName}`,
                calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
            },
            postBody,
        );

        const testPutPolicyRequest = new DummyRequest({
            bucketName,
            namespace,
            headers: { host: `${bucketName}.s3.amazonaws.com` },
            url: '/',
            post: JSON.stringify({
                Version: '2012-10-17',
                Statement: [
                    {
                        Sid: 'AllowCrossAccountReadWrite',
                        Effect: 'Allow',
                        Principal: { AWS: `arn:aws:iam::${authInfo2.shortid}:root` },
                        Action: ['s3:PutObject'],
                        Resource: [`arn:aws:s3:::${bucketName}/*`],
                    },
                ],
            }),
        });

        bucketPut(authInfo, testPutBucketRequest, log, () => {
            bucketPutPolicy(authInfo, testPutPolicyRequest, log, err => {
                assert.ifError(err);
                objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                    assert.ifError(err);
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        bucketName,
                        objectName,
                        sinon.match({ bucketOwnerId: authInfo.canonicalId }),
                        any,
                        any,
                        any,
                    );
                    done();
                });
            });
        });
    });

    it('should fail to put object when setting a crr location as the locationConstraint', done => {
        const testPutObjectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {
                    [objectLocationConstraintHeader]: LOCATION_NAME_CRR,
                },
                url: `/${bucketName}/${objectName}`,
                calculatedHash: 'vnR+tLdVF79rPPfF+7YvOg==',
            },
            postBody,
        );

        bucketPut(authInfo, testPutBucketRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                assert(err.is.InvalidArgument);
                done();
            });
        });
    });

    it('should store sha256 checksum in metadata when x-amz-checksum-sha256 header is provided', done => {
        const sha256Value = crypto.createHash('sha256').update(postBody).digest('base64');
        const request = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {
                    'host': `${bucketName}.s3.amazonaws.com`,
                    'x-amz-checksum-sha256': sha256Value,
                },
                url: '/',
            },
            postBody,
        );

        bucketPut(authInfo, testPutBucketRequest, log, err => {
            assert.ifError(err);
            objectPut(authInfo, request, undefined, log, (err, resHeaders) => {
                assert.ifError(err);
                assert.strictEqual(resHeaders['x-amz-checksum-sha256'], sha256Value);
                metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                    assert.ifError(err);
                    assert(md.checksum, 'checksum should be set in metadata');
                    assert.strictEqual(md.checksum.checksumAlgorithm, 'sha256');
                    assert.strictEqual(md.checksum.checksumValue, sha256Value);
                    assert.strictEqual(md.checksum.checksumType, 'FULL_OBJECT');
                    done();
                });
            });
        });
    });

    it('should store crc64nvme checksum in metadata when no checksum header is provided', done => {
        const expectedCrc64nvme = '5evlCr2wyO4=';
        bucketPut(authInfo, testPutBucketRequest, log, err => {
            assert.ifError(err);
            objectPut(authInfo, testPutObjectRequest, undefined, log, (err, resHeaders) => {
                assert.ifError(err);
                assert.strictEqual(resHeaders['x-amz-checksum-crc64nvme'], expectedCrc64nvme);
                metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                    assert.ifError(err);
                    assert(md.checksum, 'checksum should be set in metadata');
                    assert.strictEqual(md.checksum.checksumAlgorithm, 'crc64nvme');
                    assert.strictEqual(md.checksum.checksumValue, expectedCrc64nvme);
                    assert.strictEqual(md.checksum.checksumType, 'FULL_OBJECT');
                    done();
                });
            });
        });
    });

    it('should return crc64nvme response header for zero-byte object when no checksum header is provided', done => {
        const expectedCrc64nvme = 'AAAAAAAAAAA=';
        const zeroBytePutRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: { host: `${bucketName}.s3.amazonaws.com` },
                url: `/${bucketName}/${objectName}`,
                parsedContentLength: 0,
            },
            Buffer.alloc(0),
        );

        bucketPut(authInfo, testPutBucketRequest, log, err => {
            assert.ifError(err);
            objectPut(authInfo, zeroBytePutRequest, undefined, log, (err, resHeaders) => {
                assert.ifError(err);
                assert.strictEqual(resHeaders['x-amz-checksum-crc64nvme'], expectedCrc64nvme);
                metadata.getObjectMD(bucketName, objectName, {}, log, (err, md) => {
                    assert.ifError(err);
                    assert(md.checksum, 'checksum should be set in metadata');
                    assert.strictEqual(md.checksum.checksumAlgorithm, 'crc64nvme');
                    assert.strictEqual(md.checksum.checksumValue, expectedCrc64nvme);
                    assert.strictEqual(md.checksum.checksumType, 'FULL_OBJECT');
                    done();
                });
            });
        });
    });
});

describe('objectPut API with versioning', () => {
    beforeEach(() => {
        cleanup();
        sinon.spy(metadata, 'putObjectMD');
        testPutObjectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: { host: `${bucketName}.s3.amazonaws.com` },
                url: '/',
            },
            postBody,
        );
    });

    afterEach(() => {
        sinon.restore();
        metadata.putObjectMD = originalputObjectMD;
    });

    const objData = ['foo0', 'foo1', 'foo2'].map(str => Buffer.from(str, 'utf8'));
    const testPutObjectRequests = objData.map(data =>
        versioningTestUtils.createPutObjectRequest(bucketName, objectName, data),
    );

    it('should delete latest version when creating new null version if latest version is null version', done => {
        async.series(
            [
                callback => bucketPut(authInfo, testPutBucketRequest, log, callback),
                // putting null version by putting obj before versioning configured
                callback =>
                    objectPut(authInfo, testPutObjectRequests[0], undefined, log, err => {
                        versioningTestUtils.assertDataStoreValues(ds, [objData[0]]);
                        callback(err);
                    }),
                callback => bucketPutVersioning(authInfo, suspendVersioningRequest, log, callback),
                // creating new null version by putting obj after ver suspended
                callback =>
                    objectPut(authInfo, testPutObjectRequests[1], undefined, log, err => {
                        // wait until next tick since mem backend executes
                        // deletes in the next tick
                        setImmediate(() => {
                            // old null version should be deleted
                            versioningTestUtils.assertDataStoreValues(ds, [undefined, objData[1]]);
                            callback(err);
                        });
                    }),
                // create another null version
                callback =>
                    objectPut(authInfo, testPutObjectRequests[2], undefined, log, err => {
                        setImmediate(() => {
                            // old null version should be deleted
                            versioningTestUtils.assertDataStoreValues(ds, [undefined, undefined, objData[2]]);
                            callback(err);
                        });
                    }),
            ],
            done,
        );
    });

    describe('when null version is not the latest version', () => {
        const objData = ['foo0', 'foo1', 'foo2'].map(str => Buffer.from(str, 'utf8'));
        const testPutObjectRequests = objData.map(data =>
            versioningTestUtils.createPutObjectRequest(bucketName, objectName, data),
        );
        beforeEach(done => {
            async.series(
                [
                    callback => bucketPut(authInfo, testPutBucketRequest, log, callback),
                    // putting null version: put obj before versioning configured
                    callback => objectPut(authInfo, testPutObjectRequests[0], undefined, log, callback),
                    callback => bucketPutVersioning(authInfo, enableVersioningRequest, log, callback),
                    // put another version:
                    callback => objectPut(authInfo, testPutObjectRequests[1], undefined, log, callback),
                    callback => bucketPutVersioning(authInfo, suspendVersioningRequest, log, callback),
                ],
                err => {
                    if (err) {
                        return done(err);
                    }
                    versioningTestUtils.assertDataStoreValues(ds, objData.slice(0, 2));
                    return done();
                },
            );
        });

        it('should still delete null version when creating new null version', done => {
            objectPut(authInfo, testPutObjectRequests[2], undefined, log, err => {
                assert.ifError(err, `Unexpected err: ${err}`);
                setImmediate(() => {
                    // old null version should be deleted after putting
                    // new null version
                    versioningTestUtils.assertDataStoreValues(ds, [undefined, objData[1], objData[2]]);
                    done(err);
                });
            });
        });
    });

    it(
        'should return BadDigest error and not leave orphans ' +
            'in data when contentMD5 and completedHash do not match',
        done => {
            const testPutObjectRequest = new DummyRequest(
                {
                    bucketName,
                    namespace,
                    objectKey: objectName,
                    headers: {},
                    url: `/${bucketName}/${objectName}`,
                    contentMD5: 'vnR+tLdVF79rPPfF+7YvOg==',
                },
                Buffer.from('I am another body', 'utf8'),
            );

            bucketPut(authInfo, testPutBucketRequest, log, () => {
                objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                    assert.strictEqual(err.is.BadDigest, true);
                    // orphan objects don't get deleted
                    // until the next tick
                    // in memory
                    setImmediate(() => {
                        // Data store starts at index 1
                        assert.strictEqual(ds[0], undefined);
                        assert.strictEqual(ds[1], undefined);
                        done();
                    });
                });
            });
        },
    );

    it('should set originOp when moving master-only document to a version document', done => {
        async.series(
            [
                next => bucketPut(authInfo, testPutBucketRequest, log, next),
                next => objectPut(authInfo, testPutObjectRequest, undefined, log, next),
                next => bucketPutVersioning(authInfo, enableVersioningRequest, log, next),
                next => objectPut(authInfo, testPutObjectRequest, undefined, log, next),
                async () => {
                    // Old master-only document was moved to a proper version, with originOp overridden to prevent
                    // unexpected bucket notifications.
                    const calls = metadata.putObjectMD.getCalls();
                    sinon.assert.calledWith(
                        calls[calls.length - 2],
                        bucketName,
                        objectName,
                        sinon.match({
                            originOp: 's3:StoreNullVersion',
                        }),
                        any,
                        any,
                        any,
                    );
                },
                async () => {
                    // New version document was created with the right originOp.
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        bucketName,
                        objectName,
                        sinon.match({
                            _data: { originOp: 's3:ObjectCreated:Put' },
                        }),
                        any,
                        any,
                        any,
                    );
                },
            ],
            done,
        );
    });

    it('should not pass needOplogUpdate when writing new object', done => {
        async.series(
            [
                next => bucketPut(authInfo, testPutBucketRequest, log, next),
                next => bucketPutVersioning(authInfo, enableVersioningRequest, log, next),
                next => objectPut(authInfo, testPutObjectRequest, undefined, log, next),
                async () => {
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        bucketName,
                        objectName,
                        any,
                        sinon.match({
                            needOplogUpdate: undefined,
                            originOp: undefined,
                        }),
                        any,
                        any,
                    );
                },
            ],
            done,
        );
    });

    it('should not pass needOplogUpdate when replacing object', done => {
        async.series(
            [
                next => bucketPut(authInfo, testPutBucketRequest, log, next),
                next => bucketPutVersioning(authInfo, enableVersioningRequest, log, next),
                next => objectPut(authInfo, testPutObjectRequest, undefined, log, next),
                next => objectPut(authInfo, testPutObjectRequest, undefined, log, next),
                async () => {
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        bucketName,
                        objectName,
                        any,
                        sinon.match({
                            needOplogUpdate: undefined,
                            originOp: undefined,
                        }),
                        any,
                        any,
                    );
                },
            ],
            done,
        );
    });

    it('should not pass needOplogUpdate when replacing archived object', done => {
        const archived = {
            archiveInfo: { foo: 0, bar: 'stuff' },
        };

        async.series(
            [
                next => bucketPut(authInfo, testPutBucketRequest, log, next),
                next => bucketPutVersioning(authInfo, enableVersioningRequest, log, next),
                next => objectPut(authInfo, testPutObjectRequest, undefined, log, next),
                next => fakeMetadataArchive(bucketName, objectName, undefined, archived, next),
                next => objectPut(authInfo, testPutObjectRequest, undefined, log, next),
                async () => {
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        bucketName,
                        objectName,
                        any,
                        sinon.match({
                            needOplogUpdate: undefined,
                            originOp: undefined,
                        }),
                        any,
                        any,
                    );
                },
            ],
            done,
        );
    });
});

describe('objectPut API in ingestion bucket', () => {
    const dataClient = data.client;
    const prevDataImplName = data.implName;

    before(() => {
        // Setup multi-backend, this is required for ingestion
        data.switch(
            new storage.data.MultipleBackendGateway(
                {
                    'us-east-1': dataClient,
                    'us-east-2': dataClient,
                },
                metadata,
                data.locStorageCheckFn,
            ),
        );
        data.implName = 'multipleBackends';
    });

    after(() => {
        data.switch(dataClient);
        data.implName = prevDataImplName;
    });

    beforeEach(() => {
        cleanup();
    });

    afterEach(() => {
        sinon.restore();
    });

    const newPutObjectRequest = params => {
        const { location, versionID } = params || {};
        const r = versioningTestUtils.createPutObjectRequest(
            bucketName,
            objectName,
            Buffer.from('I am another body', 'utf8'),
        );
        if (location) {
            r.headers[objectLocationConstraintHeader] = location;
        }
        if (versionID) {
            r.headers['x-scal-s3-version-id'] = versionID;
        }
        return r;
    };
    const newPutIngestBucketRequest = location =>
        new DummyRequest({
            bucketName,
            namespace,
            headers: { host: `${bucketName}.s3.amazonaws.com` },
            url: '/',
            post:
                '<?xml version="1.0" encoding="UTF-8"?>' +
                '<CreateBucketConfiguration ' +
                'xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
                `<LocationConstraint>${location}</LocationConstraint>` +
                '</CreateBucketConfiguration>',
        });
    const archiveRestoreRequested = {
        archiveInfo: { foo: 0, bar: 'stuff' }, // opaque, can be anything...
        restoreRequestedAt: new Date().toString(),
        restoreRequestedDays: 5,
    };

    it('should use the versionID from the backend', done => {
        const versionID = versioning.VersionID.encode(versioning.VersionID.generateVersionId('0', ''));

        // Use a "mock" data location, simulating a write to an ingest location
        sinon.stub(dataClient, 'put').callsFake((writeStream, size, keyContext, reqUids, cb) => {
            cb(null, `${keyContext.bucketName}/${keyContext.objectKey}`, versionID, size, 'md5');
        });

        async.series(
            [
                next => bucketPut(authInfo, newPutIngestBucketRequest('us-east-1:ingest'), log, next),
                next =>
                    objectPut(authInfo, newPutObjectRequest(), undefined, log, (err, headers) => {
                        assert.strictEqual(headers['x-amz-version-id'], versionID);
                        next(err);
                    }),
            ],
            done,
        );
    });

    it('should not use the versionID from the backend when writing in another location', done => {
        const versionID = versioning.VersionID.encode(versioning.VersionID.generateVersionId('0', ''));

        // Use a "mock" data location, simulating a write to an ingest location
        sinon.stub(dataClient, 'put').callsFake((writeStream, size, keyContext, reqUids, cb) => {
            cb(null, `${keyContext.bucketName}/${keyContext.objectKey}`, versionID, size, 'md5');
        });

        async.series(
            [
                next => bucketPut(authInfo, newPutIngestBucketRequest('us-east-1:ingest'), log, next),
                next =>
                    objectPut(
                        authInfo,
                        newPutObjectRequest({
                            location: 'us-east-2',
                        }),
                        undefined,
                        log,
                        (err, headers) => {
                            assert.ok(headers['x-amz-version-id']);
                            assert.notEqual(headers['x-amz-version-id'], versionID);
                            next(err);
                        },
                    ),
            ],
            done,
        );
    });

    it('should not use the versionID from the backend when it is not a valid versionID', done => {
        const versionID = undefined;

        // Use a "mock" data location, simulating a write to an ingest location
        sinon.stub(dataClient, 'put').callsFake((writeStream, size, keyContext, reqUids, cb) => {
            cb(null, `${keyContext.bucketName}/${keyContext.objectKey}`, versionID, size, 'md5');
        });

        async.series(
            [
                next => bucketPut(authInfo, newPutIngestBucketRequest('us-east-1:ingest'), log, next),
                next =>
                    objectPut(authInfo, newPutObjectRequest(), undefined, log, (err, headers) => {
                        assert.ok(headers['x-amz-version-id']);
                        assert.notEqual(headers['x-amz-version-id'], versionID);
                        next(err);
                    }),
            ],
            done,
        );
    });

    it('should not use the versionID from the backend when it is not provided', done => {
        async.series(
            [
                next => bucketPut(authInfo, newPutIngestBucketRequest('us-east-1:ingest'), log, next),
                next =>
                    objectPut(authInfo, newPutObjectRequest(), undefined, log, (err, headers) => {
                        assert.ok(headers['x-amz-version-id']);
                        next(err);
                    }),
            ],
            done,
        );
    });

    it('should add versionID to backend putObject when restoring object', done => {
        const versionID = versioning.VersionID.encode(versioning.VersionID.generateVersionId('0', ''));
        const restoredVersionID = versioning.VersionID.encode(versioning.VersionID.generateVersionId('0', ''));

        // Use a "mock" data location, simulating a write to an ingest location
        sinon
            .stub(dataClient, 'put')
            .onCall(0)
            .callsFake((writeStream, size, keyContext, reqUids, cb) => {
                // First call: regular object creation, should not pass extra metadata header
                assert.strictEqual(keyContext.metaHeaders['x-amz-meta-scal-version-id'], undefined);
                cb(null, `${keyContext.bucketName}/${keyContext.objectKey}`, versionID, size, 'md5');
            })
            .onCall(1)
            .callsFake((writeStream, size, keyContext, reqUids, cb) => {
                // Second call: "restored" data, should pass extra metadata header
                assert.strictEqual(keyContext.metaHeaders['x-amz-meta-scal-version-id'], versionID);
                cb(null, `${keyContext.bucketName}/${keyContext.objectKey}`, restoredVersionID, size, 'md5');
            });

        async.series(
            [
                next => bucketPut(authInfo, newPutIngestBucketRequest('us-east-1:ingest'), log, next),
                next =>
                    objectPut(authInfo, newPutObjectRequest(), undefined, log, (err, headers) => {
                        assert.strictEqual(headers['x-amz-version-id'], versionID);
                        next(err);
                    }),
                next => fakeMetadataArchive(bucketName, objectName, versionID, archiveRestoreRequested, next),
                next =>
                    objectPut(authInfo, newPutObjectRequest({ versionID }), undefined, log, (err, headers) => {
                        assert.ok(headers['x-amz-version-id']);
                        assert.strictEqual(headers['x-amz-version-id'], versionID); // keep the same versionID
                        next(err);
                    }),
            ],
            done,
        );
    });

    it('should not add versionID to backend putObject when restoring object to another location', done => {
        const versionID = versioning.VersionID.encode(versioning.VersionID.generateVersionId('0', ''));
        const restoredVersionID = versioning.VersionID.encode(versioning.VersionID.generateVersionId('0', ''));

        // Use a "mock" data location, simulating a write to an ingest location
        sinon
            .stub(dataClient, 'put')
            .onCall(0)
            .callsFake((writeStream, size, keyContext, reqUids, cb) => {
                // First call: regular object creation, should not pass extra metadata header
                assert.strictEqual(keyContext.metaHeaders['x-amz-meta-scal-version-id'], undefined);
                cb(null, `${keyContext.bucketName}/${keyContext.objectKey}`, versionID, size, 'md5');
            })
            .onCall(1)
            .callsFake((writeStream, size, keyContext, reqUids, cb) => {
                // Second call: "restored" data, should not pass extra metadata header (different location)
                assert.strictEqual(keyContext.metaHeaders['x-amz-meta-scal-version-id'], undefined);
                cb(null, `${keyContext.bucketName}/${keyContext.objectKey}`, restoredVersionID, size, 'md5');
            });

        async.series(
            [
                next => bucketPut(authInfo, newPutIngestBucketRequest('us-east-1:ingest'), log, next),
                next =>
                    objectPut(authInfo, newPutObjectRequest(), undefined, log, (err, headers) => {
                        assert.strictEqual(headers['x-amz-version-id'], versionID);
                        next(err);
                    }),
                next => fakeMetadataArchive(bucketName, objectName, versionID, archiveRestoreRequested, next),
                next =>
                    objectPut(
                        authInfo,
                        newPutObjectRequest({
                            versionID,
                            location: 'us-east-2',
                        }),
                        undefined,
                        log,
                        (err, headers) => {
                            assert.ok(headers['x-amz-version-id']);
                            assert.strictEqual(headers['x-amz-version-id'], versionID); // keep the same versionID
                            next(err);
                        },
                    ),
            ],
            done,
        );
    });
});

describe('objectPut with objectKeyByteLimit', () => {
    const originalObjectKeyByteLimit = config.objectKeyByteLimit;

    beforeEach(() => {
        cleanup();
    });

    afterEach(() => {
        config.objectKeyByteLimit = originalObjectKeyByteLimit;
    });

    const createTestPutObjectRequest = longKey =>
        new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: longKey,
                headers: {},
                url: `/${bucketName}/${longKey}`,
            },
            postBody,
        );

    it('should reject object key longer than 915 bytes by default', done => {
        const longKey = 'a'.repeat(916);
        const testPutObjectRequest = createTestPutObjectRequest(longKey);

        bucketPut(authInfo, testPutBucketRequest, log, err => {
            assert.ifError(err);
            objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                assert(err);
                assert.strictEqual(err.KeyTooLong, true);
                assert.match(err.description, /915/);
                done();
            });
        });
    });

    it('should accept object key longer than 915 bytes with objectKeyByteLimit', done => {
        config.objectKeyByteLimit = 1024;

        const longKey = 'a'.repeat(1024);
        const testPutObjectRequest = createTestPutObjectRequest(longKey);

        bucketPut(authInfo, testPutBucketRequest, log, err => {
            assert.ifError(err);
            objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                assert.ifError(err);
                done();
            });
        });
    });

    it('should reject object key exceeding objectKeyByteLimit', done => {
        config.objectKeyByteLimit = 1024;

        const longKey = 'a'.repeat(1025);
        const testPutObjectRequest = createTestPutObjectRequest(longKey);

        bucketPut(authInfo, testPutBucketRequest, log, err => {
            assert.ifError(err);
            objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
                assert(err);
                assert.strictEqual(err.KeyTooLong, true);
                assert.match(err.description, /1024/);
                done();
            });
        });
    });
});

describe('objectPut with checksums disabled', () => {
    const sha256Value = crypto.createHash('sha256').update(postBody).digest('base64');
    let originalIntegrityChecks;

    beforeEach(done => {
        originalIntegrityChecks = config.integrityChecks;
        cleanup();
        bucketPut(authInfo, testPutBucketRequest, log, done);
    });

    afterEach(() => {
        config.integrityChecks = originalIntegrityChecks;
        cleanup();
    });

    const putRequest = headers =>
        new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: { host: `${bucketName}.s3.amazonaws.com`, ...headers },
                url: '/',
            },
            postBody,
        );

    function putDisabled(headers, cb) {
        config.integrityChecks = { enabled: false };
        return objectPut(authInfo, putRequest(headers), undefined, log, (err, resHeaders) => {
            assert.ifError(err);
            return metadata.getObjectMD(bucketName, objectName, {}, log, (mdErr, md) => {
                assert.ifError(mdErr);
                cb(resHeaders, md);
            });
        });
    }

    it('should store no checksum metadata when none is requested', done => {
        putDisabled(undefined, (resHeaders, md) => {
            // Enabled, this stores the implicit crc64nvme default.
            assert.strictEqual(md.checksum, undefined);
            assert.strictEqual(resHeaders['x-amz-checksum-crc64nvme'], undefined);
            done();
        });
    });

    it('should ignore a client-supplied checksum rather than storing it', done => {
        putDisabled({ 'x-amz-checksum-sha256': sha256Value }, (resHeaders, md) => {
            assert.strictEqual(md.checksum, undefined);
            assert.strictEqual(resHeaders['x-amz-checksum-sha256'], undefined);
            done();
        });
    });

    it('should accept a client-supplied checksum that does not match the body', done => {
        const wrong = crypto.createHash('sha256').update('not the body').digest('base64');
        putDisabled({ 'x-amz-checksum-sha256': wrong }, (resHeaders, md) => {
            assert.strictEqual(md.checksum, undefined);
            done();
        });
    });

    it('should accept a malformed checksum value', done => {
        // Enabled, this is InvalidRequest.
        putDisabled({ 'x-amz-checksum-crc32': 'not-base64!' }, (resHeaders, md) => {
            assert.strictEqual(md.checksum, undefined);
            done();
        });
    });

    it('should accept an unsupported checksum algorithm', done => {
        // Enabled, this is InvalidRequest.
        putDisabled({ 'x-amz-checksum-md5': 'AAAAAA==' }, (resHeaders, md) => {
            assert.strictEqual(md.checksum, undefined);
            done();
        });
    });

    it('should accept multiple checksum headers', done => {
        // Enabled, this is InvalidRequest.
        putDisabled({ 'x-amz-checksum-sha256': sha256Value, 'x-amz-checksum-crc32': 'AAAAAA==' }, (resHeaders, md) => {
            assert.strictEqual(md.checksum, undefined);
            done();
        });
    });

    it('should still reject a mismatched Content-MD5', done => {
        config.integrityChecks = { enabled: false };
        // checkHashMatchMD5 reads request.contentMD5, not the header.
        const request = putRequest();
        request.contentMD5 = crypto.createHash('md5').update('not the body').digest('base64');
        objectPut(authInfo, request, undefined, log, err => {
            assert(err, 'should reject');
            assert.strictEqual(err.message, 'BadDigest');
            done();
        });
    });

    it('should store no checksum for a zero-byte object', done => {
        config.integrityChecks = { enabled: false };
        const request = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: { host: `${bucketName}.s3.amazonaws.com` },
                url: '/',
            },
            Buffer.alloc(0),
        );
        objectPut(authInfo, request, undefined, log, err => {
            assert.ifError(err);
            metadata.getObjectMD(bucketName, objectName, {}, log, (mdErr, md) => {
                assert.ifError(mdErr);
                assert.strictEqual(md.checksum, undefined);
                done();
            });
        });
    });

    it('should ignore a wrong checksum on a zero-byte object', done => {
        config.integrityChecks = { enabled: false };
        const request = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: {
                    'host': `${bucketName}.s3.amazonaws.com`,
                    'x-amz-checksum-crc32': 'AAAAAA==',
                },
                url: '/',
            },
            Buffer.alloc(0),
        );
        objectPut(authInfo, request, undefined, log, err => {
            assert.ifError(err);
            metadata.getObjectMD(bucketName, objectName, {}, log, (mdErr, md) => {
                assert.ifError(mdErr);
                assert.strictEqual(md.checksum, undefined);
                done();
            });
        });
    });

    it('should store the zero-byte checksum again once re-enabled', done => {
        config.integrityChecks = { enabled: true };
        const request = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectName,
                headers: { host: `${bucketName}.s3.amazonaws.com` },
                url: '/',
            },
            Buffer.alloc(0),
        );
        objectPut(authInfo, request, undefined, log, err => {
            assert.ifError(err);
            metadata.getObjectMD(bucketName, objectName, {}, log, (mdErr, md) => {
                assert.ifError(mdErr);
                assert(md.checksum, 'enabled should store the empty-body checksum');
                assert.strictEqual(md.checksum.checksumAlgorithm, 'crc64nvme');
                done();
            });
        });
    });

    it('should store the checksum again once re-enabled', done => {
        config.integrityChecks = { enabled: true };
        objectPut(authInfo, putRequest(), undefined, log, err => {
            assert.ifError(err);
            metadata.getObjectMD(bucketName, objectName, {}, log, (mdErr, md) => {
                assert.ifError(mdErr);
                assert(md.checksum, 'enabled should store the default checksum');
                assert.strictEqual(md.checksum.checksumAlgorithm, 'crc64nvme');
                done();
            });
        });
    });
});

describe('objectPut with conditional headers', () => {
    const condBucketRequest = () =>
        new DummyRequest({
            bucketName,
            namespace,
            headers: { host: `${bucketName}.s3.amazonaws.com` },
            url: '/',
        });
    const etagOf = body => crypto.createHash('md5').update(body).digest('hex');

    function putRequest(body, headers = {}, key = objectName) {
        return new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: key,
                headers: { host: `${bucketName}.s3.amazonaws.com`, ...headers },
                url: `/${bucketName}/${key}`,
            },
            Buffer.from(body, 'utf8'),
        );
    }

    const put = request =>
        new Promise(resolve =>
            objectPut(authInfo, request, undefined, log, (err, headers) => resolve({ err, headers })),
        );

    const getMD = key =>
        new Promise(resolve => metadata.getObjectMD(bucketName, key, {}, log, (err, md) => resolve(err ? null : md)));

    const liveData = () => ds.filter(entry => entry !== undefined);

    const putVersioning = request =>
        new Promise((resolve, reject) =>
            bucketPutVersioning(authInfo, request, log, err => (err ? reject(err) : resolve())),
        );

    beforeEach(done => {
        cleanup();
        bucketPut(authInfo, condBucketRequest(), log, done);
    });

    afterEach(() => {
        sinon.restore();
    });

    it('should put with If-None-Match when the key is absent', async () => {
        const { err } = await put(putRequest('only writer', { 'if-none-match': '*' }));
        assert.ifError(err);
        assert.strictEqual((await getMD(objectName))['content-md5'], etagOf('only writer'));
    });

    it('should return PreconditionFailed and keep the object with If-None-Match on an existing key', async () => {
        assert.ifError((await put(putRequest('first writer'))).err);
        const dataBefore = liveData().length;
        const { err } = await put(putRequest('second writer', { 'if-none-match': '*' }));
        assert(err && err.is.PreconditionFailed);
        assert.strictEqual((await getMD(objectName))['content-md5'], etagOf('first writer'));
        assert.strictEqual(liveData().length, dataBefore);
    });

    it('should put with If-None-Match over a delete marker in a versioned bucket', async () => {
        await putVersioning(enableVersioningRequest);
        assert.ifError((await put(putRequest('first writer'))).err);
        await new Promise((resolve, reject) =>
            objectDelete(
                authInfo,
                new DummyRequest({
                    bucketName,
                    namespace,
                    objectKey: objectName,
                    headers: {},
                    url: `/${bucketName}/${objectName}`,
                }),
                log,
                err => (err ? reject(err) : resolve()),
            ),
        );
        assert.strictEqual((await getMD(objectName)).isDeleteMarker, true);
        const { err } = await put(putRequest('after delete', { 'if-none-match': '*' }));
        assert.ifError(err);
        assert.strictEqual((await getMD(objectName))['content-md5'], etagOf('after delete'));
    });

    it('should put with If-None-Match while a multipart upload is open on the key', async () => {
        await mpuUtils.initiateMpuP(bucketName, namespace, objectName, log);
        const { err } = await put(putRequest('single put', { 'if-none-match': '*' }));
        assert.ifError(err);
    });

    it('should put with If-Match and the current ETag', async () => {
        assert.ifError((await put(putRequest('version A'))).err);
        const { err } = await put(putRequest('version B', { 'if-match': `"${etagOf('version A')}"` }));
        assert.ifError(err);
        assert.strictEqual((await getMD(objectName))['content-md5'], etagOf('version B'));
    });

    it('should return PreconditionFailed with If-Match and another ETag', async () => {
        assert.ifError((await put(putRequest('version A'))).err);
        const { err } = await put(putRequest('version B', { 'if-match': `"${etagOf('version C')}"` }));
        assert(err && err.is.PreconditionFailed);
        assert.strictEqual((await getMD(objectName))['content-md5'], etagOf('version A'));
    });

    it('should return NoSuchKey with If-Match on an absent key', async () => {
        const { err } = await put(putRequest('created anyway', { 'if-match': `"${etagOf('x')}"` }));
        assert(err && err.is.NoSuchKey);
        assert.strictEqual(await getMD(objectName), null);
        assert.strictEqual(liveData().length, 0);
    });

    it('should pass ifNoneMatch or ifMatch to metadata.putObjectMD', async () => {
        sinon.spy(metadata, 'putObjectMD');
        assert.ifError((await put(putRequest('version A', { 'if-none-match': '*' }))).err);
        assert.strictEqual(metadata.putObjectMD.lastCall.args[3].ifNoneMatch, '*');
        assert.strictEqual(metadata.putObjectMD.lastCall.args[3].ifMatch, undefined);
        const etagA = etagOf('version A');
        assert.ifError((await put(putRequest('version B', { 'if-match': `"${etagOf('z')}", ${etagA}` }))).err);
        assert.strictEqual(metadata.putObjectMD.lastCall.args[3].ifMatch, etagA);
        assert.strictEqual(metadata.putObjectMD.lastCall.args[3].ifNoneMatch, undefined);
    });

    function rejectConditionalPuts(error) {
        const realPut = metadata.putObjectMD.bind(metadata);
        sinon.stub(metadata, 'putObjectMD').callsFake((bucket, key, md, params, log, cb) => {
            if (params && (params.ifNoneMatch !== undefined || params.ifMatch !== undefined)) {
                return cb(error);
            }
            return realPut(bucket, key, md, params, log, cb);
        });
    }

    it('should delete the data it stored when metadata rejects the condition', async () => {
        rejectConditionalPuts(errors.PreconditionFailed);
        sinon.spy(data, 'batchDelete');
        const { err } = await put(putRequest('lost the race', { 'if-none-match': '*' }));
        assert(err && err.is.PreconditionFailed);
        assert(data.batchDelete.calledOnce);
        assert.strictEqual(liveData().length, 0);
    });

    it('should return ConditionalRequestConflict from metadata unchanged and delete its data', async () => {
        assert.ifError((await put(putRequest('version A'))).err);
        rejectConditionalPuts(errors.ConditionalRequestConflict);
        sinon.spy(data, 'batchDelete');
        const { err } = await put(putRequest('version B', { 'if-match': etagOf('version A') }));
        assert(err && err.is.ConditionalRequestConflict);
        assert.strictEqual(err.code, 409);
        assert(data.batchDelete.calledOnce);
        assert.strictEqual(liveData().length, 1);
        assert.strictEqual((await getMD(objectName))['content-md5'], etagOf('version A'));
    });

    it('should not delete data on another metadata error', async () => {
        rejectConditionalPuts(errors.InternalError);
        sinon.spy(data, 'batchDelete');
        const { err } = await put(putRequest('unknown outcome', { 'if-none-match': '*' }));
        assert(err && err.is.InternalError);
        assert(data.batchDelete.notCalled);
        assert.strictEqual(liveData().length, 1);
    });

    it('should return NotImplemented and store nothing when the backend lacks support', async () => {
        sinon.stub(metadata, 'supportsConditionalPut').returns(false);
        const { err } = await put(putRequest('refused', { 'if-none-match': '*' }));
        assert(err && err.is.NotImplemented);
        assert.strictEqual(await getMD(objectName), null);
        assert.strictEqual(liveData().length, 0);
    });

    it('should check the bucket and access before refusing an unsupported header form', async () => {
        const putAs = (auth, request) =>
            new Promise(resolve => objectPut(auth, request, undefined, log, err => resolve(err)));
        const otherAccount = makeAuthInfo('accessKey2');
        assert((await putAs(otherAccount, putRequest('refused', { 'if-match': '*' }))).is.AccessDenied);
        cleanup();
        assert((await putAs(authInfo, putRequest('refused', { 'if-match': '*' }))).is.NoSuchBucket);
        assert.strictEqual(liveData().length, 0);
    });

    it('should return NotImplemented with x-scal-s3-version-id', async () => {
        const { err } = await put(putRequest('refused', { 'if-none-match': '*', 'x-scal-s3-version-id': '' }));
        assert(err && err.is.NotImplemented);
        assert.strictEqual(liveData().length, 0);
    });

    it('should ignore the headers when conditionalWrites is disabled', async () => {
        sinon.stub(config, 'conditionalWrites').value({ enabled: false });
        assert.ifError((await put(putRequest('first writer'))).err);
        const { err } = await put(putRequest('second writer', { 'if-none-match': '*' }));
        assert.ifError(err);
        assert.strictEqual((await getMD(objectName))['content-md5'], etagOf('second writer'));
    });

    it('should overwrite without conditional headers', async () => {
        assert.ifError((await put(putRequest('first writer'))).err);
        assert.ifError((await put(putRequest('second writer'))).err);
        assert.strictEqual((await getMD(objectName))['content-md5'], etagOf('second writer'));
    });
});
