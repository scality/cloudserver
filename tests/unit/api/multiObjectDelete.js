const crypto = require('crypto');
const assert = require('assert');
const { auth, errors, storage } = require('@scality/arsenal');

const {
    decodeObjectVersion,
    getObjMetadataAndDelete,
    initializeMultiObjectDeleteWithBatchingSupport,
} = require('../../../lib/api/multiObjectDelete');
const multiObjectDelete = require('../../../lib/api/multiObjectDelete');
const { cleanup, DummyRequestLogger, makeAuthInfo, versioningTestUtils } = require('../helpers');
const DummyRequest = require('../DummyRequest');
const { bucketPut } = require('../../../lib/api/bucketPut');
const bucketPutPolicy = require('../../../lib/api/bucketPutPolicy');
const bucketPutACL = require('../../../lib/api/bucketPutACL');
const bucketPutVersioning = require('../../../lib/api/bucketPutVersioning');
const constants = require('../../../constants');
const metadataWrapper = require('../../../lib/metadata/wrapper');
const objectPut = require('../../../lib/api/objectPut');
const { config } = require('../../../lib/Config');
const log = new DummyRequestLogger();

const { metadata } = storage.metadata.inMemory.metadata;
const { ds } = storage.data.inMemory.datastore;
const metadataswitch = require('../metadataswitch');
const sinon = require('sinon');

const canonicalID = 'accessKey1';
const authInfo = makeAuthInfo(canonicalID);
const namespace = 'default';
const bucketName = 'bucketname';
const postBody = Buffer.from('I am a body', 'utf8');
const contentLength = 2 * postBody.length;
const objectKey1 = 'objectName1';
const objectKey2 = 'objectName2';
const metadataUtils = require('../../../lib/metadata/metadataUtils');
const services = require('../../../lib/services');
const vault = require('../../../lib/auth/vault');
const { validObjectKeys } = require('../../../lib/routes/routeVeeam');
const { BucketInfo } = require('@scality/arsenal/build/lib/models');
const testBucketPutRequest = new DummyRequest({
    bucketName,
    namespace,
    headers: {},
    url: `/${bucketName}`,
});

describe('getObjMetadataAndDelete function for multiObjectDelete', () => {
    let testPutObjectRequest1;
    let testPutObjectRequest2;
    const request = new DummyRequest(
        {
            headers: {},
            parsedContentLength: contentLength,
        },
        postBody,
    );
    const bucket = {
        isVersioningEnabled: () => false,
        getVersioningConfiguration: () => null,
        getQuota: () => 0,
        isObjectLockEnabled: () => false,
    };

    beforeEach(done => {
        cleanup();
        sinon.spy(metadataswitch, 'deleteObjectMD');
        testPutObjectRequest1 = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectKey1,
                headers: {},
                url: `/${bucketName}/${objectKey1}`,
            },
            postBody,
        );
        testPutObjectRequest2 = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: objectKey2,
                headers: {},
                url: `/${bucketName}/${objectKey2}`,
            },
            postBody,
        );
        bucketPut(authInfo, testBucketPutRequest, log, () => {
            objectPut(authInfo, testPutObjectRequest1, undefined, log, () => {
                objectPut(authInfo, testPutObjectRequest2, undefined, log, () => {
                    assert.strictEqual(metadata.keyMaps.get(bucketName).has(objectKey1), true);
                    assert.strictEqual(metadata.keyMaps.get(bucketName).has(objectKey2), true);
                    done();
                });
            });
        });
    });

    afterEach(() => {
        sinon.restore();
    });

    it('should successfully get object metadata and then delete metadata and data', done => {
        getObjMetadataAndDelete(
            authInfo,
            'foo',
            request,
            bucketName,
            bucket,
            true,
            [],
            [{ key: objectKey1 }, { key: objectKey2 }],
            log,
            (err, quietSetting, errorResults, numOfObjects, successfullyDeleted, totalContentLengthDeleted) => {
                assert.ifError(err);
                assert.strictEqual(quietSetting, true);
                assert.deepStrictEqual(errorResults, []);
                assert.strictEqual(numOfObjects, 2);
                assert.strictEqual(totalContentLengthDeleted, contentLength);
                assert.strictEqual(metadata.keyMaps.get(bucketName).has(objectKey1), false);
                assert.strictEqual(metadata.keyMaps.get(bucketName).has(objectKey2), false);
                // call to delete data is async so wait 20 ms to check
                // that data deleted
                setTimeout(() => {
                    // eslint-disable-next-line no-sparse-arrays
                    assert.deepStrictEqual(ds, [, , ,]);
                    done();
                }, 20);
            },
        );
    });

    it('should return success results if no such key', done => {
        getObjMetadataAndDelete(
            authInfo,
            'foo',
            request,
            bucketName,
            bucket,
            true,
            [],
            [{ key: 'madeup1' }, { key: 'madeup2' }],
            log,
            (err, quietSetting, errorResults, numOfObjects, successfullyDeleted, totalContentLengthDeleted) => {
                assert.ifError(err);
                assert.strictEqual(quietSetting, true);
                assert.deepStrictEqual(errorResults, []);
                assert.strictEqual(numOfObjects, 0);
                assert.strictEqual(totalContentLengthDeleted, 0);
                assert.strictEqual(metadata.keyMaps.get(bucketName).has(objectKey1), true);
                assert.strictEqual(metadata.keyMaps.get(bucketName).has(objectKey2), true);
                done();
            },
        );
    });

    it('should return error results if err from metadata getting object is error other than NoSuchKey', done => {
        // we fake an error by calling on an imaginary bucket
        // even though the getObjMetadataAndDelete function would
        // never be called if there was no bucket (would error out earlier
        // in API)
        getObjMetadataAndDelete(
            authInfo,
            'foo',
            request,
            'madeupbucket',
            bucket,
            true,
            [],
            [{ key: objectKey1 }, { key: objectKey2 }],
            log,
            (err, quietSetting, errorResults, numOfObjects, successfullyDeleted, totalContentLengthDeleted) => {
                assert.ifError(err);
                assert.strictEqual(quietSetting, true);
                assert.deepStrictEqual(errorResults, [
                    {
                        entry: { key: objectKey1 },
                        error: errors.NoSuchBucket,
                    },
                    {
                        entry: { key: objectKey2 },
                        error: errors.NoSuchBucket,
                    },
                ]);
                assert.strictEqual(totalContentLengthDeleted, 0);
                assert.strictEqual(metadata.keyMaps.get(bucketName).has(objectKey1), true);
                assert.strictEqual(metadata.keyMaps.get(bucketName).has(objectKey2), true);
                done();
            },
        );
    });

    it('should return no error or success results if no objects in play', done => {
        getObjMetadataAndDelete(
            authInfo,
            'foo',
            request,
            bucketName,
            bucket,
            true,
            [],
            [],
            log,
            (err, quietSetting, errorResults, numOfObjects, successfullyDeleted, totalContentLengthDeleted) => {
                assert.ifError(err);
                assert.strictEqual(quietSetting, true);
                assert.deepStrictEqual(errorResults, []);
                assert.strictEqual(numOfObjects, 0);
                assert.strictEqual(totalContentLengthDeleted, 0);
                done();
            },
        );
    });

    it('should pass along error results', done => {
        const errorResultsSample = [
            {
                key: 'somekey1',
                error: errors.AccessDenied,
            },
            {
                key: 'somekey2',
                error: errors.AccessDenied,
            },
        ];
        getObjMetadataAndDelete(
            authInfo,
            'foo',
            request,
            bucketName,
            bucket,
            true,
            errorResultsSample,
            [{ key: objectKey1 }, { key: objectKey2 }],
            log,
            (err, quietSetting, errorResults, numOfObjects, successfullyDeleted, totalContentLengthDeleted) => {
                assert.ifError(err);
                assert.strictEqual(quietSetting, true);
                assert.deepStrictEqual(errorResults, errorResultsSample);
                assert.strictEqual(numOfObjects, 2);
                assert.strictEqual(totalContentLengthDeleted, contentLength);
                done();
            },
        );
    });

    it('should properly batch delete data even if there are errors in other objects', done => {
        const deleteObjectStub = sinon.stub(services, 'deleteObject');
        deleteObjectStub.onCall(0).callsArgWith(7, errors.InternalError);
        deleteObjectStub.onCall(1).callsArgWith(7, null);

        getObjMetadataAndDelete(
            authInfo,
            'foo',
            request,
            bucketName,
            bucket,
            true,
            [],
            [{ key: objectKey1 }, { key: objectKey2 }],
            log,
            (err, quietSetting, errorResults, numOfObjects, successfullyDeleted, totalContentLengthDeleted) => {
                assert.ifError(err);
                assert.strictEqual(quietSetting, true);
                assert.deepStrictEqual(errorResults, [
                    {
                        entry: {
                            key: objectKey1,
                        },
                        error: errors.InternalError,
                    },
                ]);
                assert.strictEqual(numOfObjects, 1);
                assert.strictEqual(totalContentLengthDeleted, contentLength / 2);
                // Expect still in memory as we stubbed the function
                assert.strictEqual(metadata.keyMaps.get(bucketName).has(objectKey1), true);
                assert.strictEqual(metadata.keyMaps.get(bucketName).has(objectKey2), true);
                // ensure object 2 only is in the list of successful deletions
                assert.strictEqual(successfullyDeleted.length, 1);
                assert.deepStrictEqual(successfullyDeleted[0].entry.key, objectKey2);
                return done();
            },
        );
    });

    [
        { desc: 'under legal hold', lockMD: { legalHold: true } },
        {
            desc: 'under compliance retention',
            lockMD: {
                retentionMode: 'COMPLIANCE',
                retentionDate: new Date(Date.now() + 3600 * 1000).toISOString(),
            },
        },
    ].forEach(({ desc, lockMD }) => {
        it(`should not delete a version ${desc} when the bucket is not object-lock enabled`, done => {
            // Lock state written below the API, e.g. by DR replication
            Object.assign(metadata.keyMaps.get(bucketName).get(objectKey1), lockMD);

            getObjMetadataAndDelete(
                authInfo,
                'foo',
                request,
                bucketName,
                bucket,
                true,
                [],
                [{ key: objectKey1, versionId: 'null' }, { key: objectKey2 }],
                log,
                (err, quietSetting, errorResults, numOfObjects, successfullyDeleted) => {
                    assert.ifError(err);
                    assert.deepStrictEqual(errorResults, [
                        {
                            entry: { key: objectKey1, versionId: 'null' },
                            error: errors.AccessDenied,
                            objectLocked: true,
                        },
                    ]);
                    assert.deepStrictEqual(
                        successfullyDeleted.map(d => d.entry.key),
                        [objectKey2],
                    );
                    assert.strictEqual(metadata.keyMaps.get(bucketName).has(objectKey1), true);
                    done();
                },
            );
        });
    });

    it('should pass overheadField to metadata', done => {
        getObjMetadataAndDelete(
            authInfo,
            'foo',
            request,
            bucketName,
            bucket,
            true,
            [],
            [{ key: objectKey1 }, { key: objectKey2 }],
            log,
            (err, quietSetting, errorResults, numOfObjects) => {
                assert.ifError(err);
                assert.strictEqual(numOfObjects, 2);
                sinon.assert.calledWith(
                    metadataswitch.deleteObjectMD,
                    bucketName,
                    objectKey1,
                    sinon.match({ overheadField: sinon.match.array }),
                    sinon.match.any,
                    sinon.match.any,
                );
                sinon.assert.calledWith(
                    metadataswitch.deleteObjectMD,
                    bucketName,
                    objectKey2,
                    sinon.match({ overheadField: sinon.match.array }),
                    sinon.match.any,
                    sinon.match.any,
                );
                done();
            },
        );
    });
});

describe('initializeMultiObjectDeleteWithBatchingSupport', () => {
    let bucketName;
    let inPlay;
    let log;
    let callback;

    const wasMultiObjectDeleteEnabled = config.multiObjectDeleteEnableOptimizations;

    beforeEach(() => {
        bucketName = 'myBucket';
        inPlay = { one: 'object1', two: 'object2' };
        log = {};
        callback = sinon.spy();

        config.multiObjectDeleteEnableOptimizations = true;
    });

    afterEach(() => {
        sinon.restore();
        config.multiObjectDeleteEnableOptimizations = wasMultiObjectDeleteEnabled;
    });

    it('should not throw if the decodeObjectVersion function fails', done => {
        const metadataGetObjectsStub = sinon.stub(metadataUtils, 'metadataGetObjects').yields(null, {});
        sinon.stub(multiObjectDelete, 'decodeObjectVersion').returns([new Error('decode error')]);

        initializeMultiObjectDeleteWithBatchingSupport(bucketName, inPlay, log, callback);

        assert.strictEqual(metadataGetObjectsStub.callCount, 1);
        sinon.assert.calledOnce(callback);
        assert.strictEqual(callback.getCall(0).args[0], null);
        assert.deepStrictEqual(callback.getCall(0).args[1], {});
        done();
    });

    it('should call the batching method if the backend supports it', done => {
        const metadataGetObjectsStub = sinon.stub(metadataUtils, 'metadataGetObjects').yields(null, {});
        const objectVersion = 'someVersionId';
        sinon.stub(multiObjectDelete, 'decodeObjectVersion').returns([null, objectVersion]);

        initializeMultiObjectDeleteWithBatchingSupport(bucketName, inPlay, log, callback);

        assert.strictEqual(metadataGetObjectsStub.callCount, 1);
        sinon.assert.calledOnce(callback);
        assert.strictEqual(callback.getCall(0).args[0], null);
        done();
    });

    it('should not return an error if the metadataGetObjects function fails', done => {
        const metadataGetObjectsStub = sinon
            .stub(metadataUtils, 'metadataGetObjects')
            .yields(new Error('metadata error'), null);
        const objectVersion = 'someVersionId';
        sinon.stub(multiObjectDelete, 'decodeObjectVersion').returns([null, objectVersion]);

        initializeMultiObjectDeleteWithBatchingSupport(bucketName, inPlay, log, callback);

        assert.strictEqual(metadataGetObjectsStub.callCount, 1);
        sinon.assert.calledOnce(callback);
        assert.strictEqual(callback.getCall(0).args[0] instanceof Error, false);
        assert.deepStrictEqual(callback.getCall(0).args[1], {});
        done();
    });

    it('should populate the cache when the backend supports it', done => {
        const expectedOutput = {
            one: {
                value: 'object1',
            },
            two: {
                value: 'object2',
            },
        };
        const metadataGetObjectsStub = sinon.stub(metadataUtils, 'metadataGetObjects').yields(null, expectedOutput);
        const objectVersion = 'someVersionId';
        sinon.stub(multiObjectDelete, 'decodeObjectVersion').returns([null, objectVersion]);

        initializeMultiObjectDeleteWithBatchingSupport(bucketName, inPlay, log, callback);

        assert.strictEqual(metadataGetObjectsStub.callCount, 1);
        sinon.assert.calledOnce(callback);
        assert.strictEqual(callback.getCall(0).args[0], null);
        assert.deepStrictEqual(callback.getCall(0).args[1], expectedOutput);
        done();
    });
});

describe('decodeObjectVersion function helper', () => {
    it('should throw error for invalid version IDs', () => {
        const ret = decodeObjectVersion({
            versionId: '\0',
        });
        assert(ret[0].is.NoSuchVersion);
    });

    it('should return "null" for null versionId', () => {
        const ret = decodeObjectVersion({
            versionId: 'null',
        });
        assert.strictEqual(ret[0], null);
        assert.strictEqual(ret[1], 'null');
    });

    it('should return null error on success', () => {
        const ret = decodeObjectVersion({});
        assert.ifError(ret[0]);
        assert.deepStrictEqual(ret[1], undefined);
    });
});

describe('multiObjectDelete function', () => {
    afterEach(() => {
        sinon.restore();
    });

    it('should not authorize the bucket and initial IAM authorization results', done => {
        const post = '<Delete><Object><Key>objectname</Key></Object></Delete>';
        const request = new DummyRequest({
            bucketName: 'bucketname',
            objectKey: 'objectname',
            parsedHost: 'localhost',
            headers: {
                'content-md5': crypto.createHash('md5').update(post, 'utf8').digest('base64'),
            },
            post,
            socket: {
                remoteAddress: '127.0.0.1',
            },
            url: '/bucketname',
        });
        const authInfo = makeAuthInfo('123456');

        sinon
            .stub(metadataWrapper, 'getBucket')
            .callsFake((bucketName, log, cb) =>
                cb(null, new BucketInfo('bucketname', '123456', 'accountA', new Date().toISOString(), 15), undefined),
            );

        multiObjectDelete.multiObjectDelete(authInfo, request, log, (err, res) => {
            // Expected result is an access denied on the object, and no error, as the API was authorized
            assert.strictEqual(err, null);
            assert.strictEqual(res.includes('<Error><Key>objectname</Key><Code>AccessDenied</Code>'), true);
            done();
        });
    });
});

describe('multiObjectDelete checkPolicies request context', () => {
    afterEach(() => {
        sinon.restore();
    });

    it('should forward auth params unswapped to vault, including a zero signatureAge', done => {
        const post = '<Delete><Object><Key>objectname</Key></Object></Delete>';
        const request = new DummyRequest({
            bucketName: 'bucketname',
            objectKey: 'objectname',
            parsedHost: 'localhost',
            headers: {
                'content-md5': crypto.createHash('md5').update(post, 'utf8').digest('base64'),
            },
            post,
            socket: {
                remoteAddress: '127.0.0.1',
            },
            url: '/bucketname',
        });
        // IAM user so that the request goes through the checkPolicies path
        const userAuthInfo = makeAuthInfo('accessKey1', 'testuser');

        sinon
            .stub(metadataWrapper, 'getBucket')
            .callsFake((bucketName, log, cb) =>
                cb(
                    null,
                    new BucketInfo(
                        'bucketname',
                        userAuthInfo.getCanonicalID(),
                        'accountA',
                        new Date().toISOString(),
                        15,
                    ),
                    undefined,
                ),
            );
        sinon.stub(auth.server, 'extractParams').returns({
            params: {
                version: 4,
                data: {
                    signatureVersion: 'AWS4-HMAC-SHA256',
                    authType: 'REST-HEADER',
                    signatureAge: 0,
                },
            },
        });
        const checkPoliciesStub = sinon
            .stub(vault, 'checkPolicies')
            .callsFake((requestContextParams, arn, log, cb) => cb(errors.AccessDenied));

        multiObjectDelete.multiObjectDelete(userAuthInfo, request, log, err => {
            assert.strictEqual(err, null);
            sinon.assert.calledOnce(checkPoliciesStub);
            const { constantParams } = checkPoliciesStub.getCall(0).args[0];
            assert.strictEqual(constantParams.signatureVersion, 'AWS4-HMAC-SHA256');
            assert.strictEqual(constantParams.authType, 'REST-HEADER');
            assert.strictEqual(constantParams.signatureAge, 0);
            done();
        });
    });
});

describe('multiObjectDelete per-key authorization results', () => {
    // IAM user within the bucket owner account, so that the request
    // goes through the checkPolicies path
    const userAuthInfo = makeAuthInfo(canonicalID, 'testuser');
    // IAM user of another account
    const altAccountUserAuthInfo = makeAuthInfo('accessKey2', 'otheruser');
    // requesters that do not go through Vault
    const altAccountAuthInfo = makeAuthInfo('accessKey2');
    const publicAuthInfo = makeAuthInfo(constants.publicId);
    // the same requesters, with a bucket ACL that lets them delete
    const requestersWithAcl = [
        {
            requester: 'a cross-account root with a bucket WRITE grant',
            requesterAuthInfo: altAccountAuthInfo,
            aclHeaders: { 'x-amz-grant-write': `id=${altAccountAuthInfo.getCanonicalID()}` },
        },
        {
            requester: 'an anonymous requester on a public-read-write bucket',
            requesterAuthInfo: publicAuthInfo,
            aclHeaders: { 'x-amz-acl': 'public-read-write' },
        },
    ];

    // keys are either a key name or { key, versionId }
    function makeDeleteRequest(keys) {
        const objects = keys.map(entry => {
            const { key, versionId } = typeof entry === 'string' ? { key: entry } : entry;
            return `<Object><Key>${key}</Key>${versionId ? `<VersionId>${versionId}</VersionId>` : ''}</Object>`;
        });
        const post = `<Delete>${objects.join('')}</Delete>`;
        return new DummyRequest({
            bucketName,
            namespace,
            parsedHost: 'localhost',
            headers: {
                'content-md5': crypto.createHash('md5').update(post, 'utf8').digest('base64'),
            },
            post,
            url: `/${bucketName}`,
            socket: {
                remoteAddress: '127.0.0.1',
            },
        });
    }

    function putObject(key, cb) {
        const putRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey: key,
                headers: {},
                url: `/${bucketName}/${key}`,
            },
            postBody,
        );
        return objectPut(authInfo, putRequest, undefined, log, cb);
    }

    function putBucketPolicy(statement, cb) {
        const putPolicyRequest = new DummyRequest({
            bucketName,
            namespace,
            headers: { host: `${bucketName}.s3.amazonaws.com` },
            url: '/',
            socket: {},
            post: JSON.stringify({ Version: '2012-10-17', Statement: [statement] }),
        });
        return bucketPutPolicy(authInfo, putPolicyRequest, log, cb);
    }

    function putBucketACL(aclHeaders, cb) {
        const putACLRequest = {
            bucketName,
            namespace,
            headers: { host: `${bucketName}.s3.amazonaws.com`, ...aclHeaders },
            url: '/?acl',
            query: { acl: '' },
            actionImplicitDenies: false,
        };
        return bucketPutACL(authInfo, putACLRequest, log, cb);
    }

    beforeEach(done => {
        cleanup();
        sinon.stub(auth.server, 'extractParams').returns({
            params: {
                version: 4,
                data: {
                    signatureVersion: 'AWS4-HMAC-SHA256',
                    authType: 'REST-HEADER',
                    signatureAge: 0,
                },
            },
        });
        // Mimic a Vault user policy that only allows deleting allow/*:
        // explicit allow on allow/*, implicit deny on everything else
        sinon.stub(vault, 'checkPolicies').callsFake((requestContextParams, arn, log, cb) => {
            const results = requestContextParams.parameterize.specificResource.map(entry => ({
                isAllowed: entry.key.startsWith('allow/'),
                isImplicit: !entry.key.startsWith('allow/'),
                arn: `arn:aws:s3:::${bucketName}/${entry.key}`,
                // as Vault does, a key with a version ID is authorized as objectDeleteVersion
                action: entry.versionId ? 'objectDeleteVersion' : 'objectDelete',
                versionId: entry.versionId,
            }));
            return cb(null, results);
        });
        bucketPut(authInfo, testBucketPutRequest, log, done);
    });

    afterEach(() => {
        sinon.restore();
    });

    it('should deny a denied key even when the last key of the request is allowed', done => {
        putObject('deny/d', () =>
            putObject('allow/d', () => {
                const request = makeDeleteRequest(['deny/d', 'allow/d']);
                multiObjectDelete.multiObjectDelete(userAuthInfo, request, log, (err, xml) => {
                    assert.strictEqual(err, null);
                    assert.match(xml, /<Error><Key>deny\/d<\/Key><Code>AccessDenied<\/Code>/);
                    assert.match(xml, /<Deleted><Key>allow\/d<\/Key><\/Deleted>/);
                    assert.strictEqual(metadata.keyMaps.get(bucketName).has('deny/d'), true);
                    assert.strictEqual(metadata.keyMaps.get(bucketName).has('allow/d'), false);
                    done();
                });
            }),
        );
    });

    it('should allow an allowed key even when the last key of the request is denied', done => {
        putObject('allow/e', () =>
            putObject('deny/e', () => {
                const request = makeDeleteRequest(['allow/e', 'deny/e']);
                multiObjectDelete.multiObjectDelete(userAuthInfo, request, log, (err, xml) => {
                    assert.strictEqual(err, null);
                    assert.match(xml, /<Deleted><Key>allow\/e<\/Key><\/Deleted>/);
                    assert.match(xml, /<Error><Key>deny\/e<\/Key><Code>AccessDenied<\/Code>/);
                    assert.strictEqual(metadata.keyMaps.get(bucketName).has('allow/e'), false);
                    assert.strictEqual(metadata.keyMaps.get(bucketName).has('deny/e'), true);
                    done();
                });
            }),
        );
    });

    describe('with a bucket policy denying the deletion of allow/protected/*', () => {
        beforeEach(done =>
            putBucketPolicy(
                {
                    Effect: 'Deny',
                    Principal: '*',
                    Action: 's3:DeleteObject',
                    Resource: `arn:aws:s3:::${bucketName}/allow/protected/*`,
                },
                done,
            ),
        );

        it('should deny a key matched by the bucket policy and delete the others', done => {
            putObject('allow/protected/p', () =>
                putObject('allow/p', () => {
                    const request = makeDeleteRequest(['allow/protected/p', 'allow/p']);
                    multiObjectDelete.multiObjectDelete(userAuthInfo, request, log, (err, xml) => {
                        assert.strictEqual(err, null);
                        assert.match(xml, /<Error><Key>allow\/protected\/p<\/Key><Code>AccessDenied<\/Code>/);
                        assert.match(xml, /<Deleted><Key>allow\/p<\/Key><\/Deleted>/);
                        assert.strictEqual(metadata.keyMaps.get(bucketName).has('allow/protected/p'), true);
                        assert.strictEqual(metadata.keyMaps.get(bucketName).has('allow/p'), false);
                        done();
                    });
                }),
            );
        });

        it('should deny a key matched by the bucket policy when it is the only key', done => {
            putObject('allow/protected/q', () => {
                const request = makeDeleteRequest(['allow/protected/q']);
                multiObjectDelete.multiObjectDelete(userAuthInfo, request, log, (err, xml) => {
                    assert.strictEqual(err, null);
                    assert.match(xml, /<Error><Key>allow\/protected\/q<\/Key><Code>AccessDenied<\/Code>/);
                    assert.strictEqual(metadata.keyMaps.get(bucketName).has('allow/protected/q'), true);
                    done();
                });
            });
        });

        requestersWithAcl.forEach(({ requester, requesterAuthInfo, aclHeaders }) => {
            it(`should deny a key matched by the bucket policy and delete the others for ${requester}`, done => {
                putBucketACL(aclHeaders, err => {
                    assert.ifError(err);
                    putObject('allow/protected/r', () =>
                        putObject('allow/r', () => {
                            const request = makeDeleteRequest(['allow/protected/r', 'allow/r']);
                            multiObjectDelete.multiObjectDelete(requesterAuthInfo, request, log, (err, xml) => {
                                assert.strictEqual(err, null);
                                assert.match(xml, /<Error><Key>allow\/protected\/r<\/Key><Code>AccessDenied<\/Code>/);
                                assert.match(xml, /<Deleted><Key>allow\/r<\/Key><\/Deleted>/);
                                assert.strictEqual(metadata.keyMaps.get(bucketName).has('allow/protected/r'), true);
                                assert.strictEqual(metadata.keyMaps.get(bucketName).has('allow/r'), false);
                                done();
                            });
                        }),
                    );
                });
            });
        });
    });

    describe('with a bucket policy allowing the deletion of allow/shared/*', () => {
        beforeEach(done =>
            putBucketPolicy(
                {
                    Effect: 'Allow',
                    Principal: '*',
                    Action: 's3:DeleteObject',
                    Resource: `arn:aws:s3:::${bucketName}/allow/shared/*`,
                },
                done,
            ),
        );

        [
            { requester: 'a cross-account IAM user', requesterAuthInfo: altAccountUserAuthInfo },
            { requester: 'a cross-account root', requesterAuthInfo: altAccountAuthInfo },
            { requester: 'an anonymous requester', requesterAuthInfo: publicAuthInfo },
        ].forEach(({ requester, requesterAuthInfo }) => {
            it(`should delete a key allowed by the bucket policy and deny the others for ${requester}`, done => {
                putObject('allow/shared/s', () =>
                    putObject('allow/s', () => {
                        const request = makeDeleteRequest(['allow/shared/s', 'allow/s']);
                        multiObjectDelete.multiObjectDelete(requesterAuthInfo, request, log, (err, xml) => {
                            assert.strictEqual(err, null);
                            assert.match(xml, /<Deleted><Key>allow\/shared\/s<\/Key><\/Deleted>/);
                            assert.match(xml, /<Error><Key>allow\/s<\/Key><Code>AccessDenied<\/Code>/);
                            assert.strictEqual(metadata.keyMaps.get(bucketName).has('allow/shared/s'), false);
                            assert.strictEqual(metadata.keyMaps.get(bucketName).has('allow/s'), true);
                            done();
                        });
                    }),
                );
            });
        });
    });

    describe('with a bucket policy allowing the deletion of allow/shared/* in a statement on the bucket too', () => {
        beforeEach(done =>
            putBucketPolicy(
                {
                    Effect: 'Allow',
                    Principal: '*',
                    Action: ['s3:ListBucket', 's3:DeleteObject'],
                    Resource: [`arn:aws:s3:::${bucketName}`, `arn:aws:s3:::${bucketName}/allow/shared/*`],
                },
                done,
            ),
        );

        [
            { requester: 'a cross-account IAM user', requesterAuthInfo: altAccountUserAuthInfo },
            { requester: 'a cross-account root', requesterAuthInfo: altAccountAuthInfo },
            { requester: 'an anonymous requester', requesterAuthInfo: publicAuthInfo },
        ].forEach(({ requester, requesterAuthInfo }) => {
            it(`should only delete the keys allowed by the bucket policy for ${requester}`, done => {
                putObject('allow/shared/t', () =>
                    putObject('allow/t', () => {
                        const request = makeDeleteRequest(['allow/shared/t', 'allow/t']);
                        multiObjectDelete.multiObjectDelete(requesterAuthInfo, request, log, (err, xml) => {
                            assert.strictEqual(err, null);
                            assert.match(xml, /<Deleted><Key>allow\/shared\/t<\/Key><\/Deleted>/);
                            assert.match(xml, /<Error><Key>allow\/t<\/Key><Code>AccessDenied<\/Code>/);
                            assert.strictEqual(metadata.keyMaps.get(bucketName).has('allow/shared/t'), false);
                            assert.strictEqual(metadata.keyMaps.get(bucketName).has('allow/t'), true);
                            done();
                        });
                    }),
                );
            });
        });
    });

    describe('with a bucket policy denying everything on the bucket alone', () => {
        beforeEach(done =>
            putBucketPolicy(
                {
                    Effect: 'Deny',
                    Principal: '*',
                    Action: 's3:*',
                    Resource: `arn:aws:s3:::${bucketName}`,
                },
                done,
            ),
        );

        it('should not apply the statement to the keys, as for DeleteObject', done => {
            putObject('allow/u', () => {
                const request = makeDeleteRequest(['allow/u']);
                multiObjectDelete.multiObjectDelete(userAuthInfo, request, log, (err, xml) => {
                    assert.strictEqual(err, null);
                    assert.match(xml, /<Deleted><Key>allow\/u<\/Key><\/Deleted>/);
                    assert.strictEqual(metadata.keyMaps.get(bucketName).has('allow/u'), false);
                    done();
                });
            });
        });
    });

    describe('with versioning and a bucket policy denying the deletion of versions', () => {
        beforeEach(done =>
            bucketPutVersioning(
                authInfo,
                versioningTestUtils.createBucketPutVersioningReq(bucketName, 'Enabled'),
                log,
                err => {
                    assert.ifError(err);
                    putBucketPolicy(
                        {
                            Effect: 'Deny',
                            Principal: '*',
                            Action: 's3:DeleteObjectVersion',
                            Resource: `arn:aws:s3:::${bucketName}/*`,
                        },
                        done,
                    );
                },
            ),
        );

        function deleteVersionAndKey(requesterAuthInfo, done) {
            putObject('allow/v', (err, resHeaders) => {
                assert.ifError(err);
                const versionId = resHeaders['x-amz-version-id'];
                putObject('allow/w', () => {
                    const request = makeDeleteRequest([{ key: 'allow/v', versionId }, 'allow/w']);
                    multiObjectDelete.multiObjectDelete(requesterAuthInfo, request, log, (err, xml) => {
                        assert.strictEqual(err, null);
                        assert.match(xml, /<Error><Key>allow\/v<\/Key><Code>AccessDenied<\/Code><VersionId>/);
                        assert.match(xml, /<Deleted><Key>allow\/w<\/Key>/);
                        // the only version of allow/v is kept
                        assert.strictEqual(metadata.keyMaps.get(bucketName).has('allow/v'), true);
                        done();
                    });
                });
            });
        }

        it('should deny the deletion of a version and delete the others for an IAM user', done =>
            deleteVersionAndKey(userAuthInfo, done));

        requestersWithAcl.forEach(({ requester, requesterAuthInfo, aclHeaders }) => {
            it(`should deny the deletion of a version and delete the others for ${requester}`, done => {
                putBucketACL(aclHeaders, err => {
                    assert.ifError(err);
                    deleteVersionAndKey(requesterAuthInfo, done);
                });
            });
        });
    });

    describe('with a Veeam capacity file', () => {
        const capacityKey = validObjectKeys.find(key => key.endsWith('capacity.xml'));

        beforeEach(done => {
            // the IAM user is allowed to delete every key
            vault.checkPolicies.callsFake((requestContextParams, arn, log, cb) =>
                cb(
                    null,
                    requestContextParams.parameterize.specificResource.map(entry => ({
                        isAllowed: true,
                        isImplicit: false,
                        arn: `arn:aws:s3:::${bucketName}/${entry.key}`,
                        action: 'objectDelete',
                        versionId: entry.versionId,
                    })),
                ),
            );
            metadataWrapper.getBucket(bucketName, log, (err, bucketMD) => {
                assert.ifError(err);
                bucketMD.setCapabilities({
                    VeeamSOSApi: {
                        CapacityInfo: { Capacity: 1, Available: 1, Used: 0, LastModified: new Date().toISOString() },
                    },
                });
                metadataWrapper.updateBucket(bucketName, bucketMD, log, done);
            });
        });

        [
            { requester: 'an IAM user', requesterAuthInfo: userAuthInfo },
            { requester: 'the bucket owner account', requesterAuthInfo: authInfo },
        ].forEach(({ requester, requesterAuthInfo }) => {
            it(`should delete it from the bucket capabilities for ${requester}`, done => {
                const request = makeDeleteRequest([capacityKey]);
                multiObjectDelete.multiObjectDelete(requesterAuthInfo, request, log, err => {
                    assert.strictEqual(err, null);
                    metadataWrapper.getBucket(bucketName, log, (err, bucketMD) => {
                        assert.ifError(err);
                        assert.strictEqual(bucketMD.getCapabilities()?.VeeamSOSApi?.CapacityInfo, undefined);
                        done();
                    });
                });
            });
        });
    });
});
