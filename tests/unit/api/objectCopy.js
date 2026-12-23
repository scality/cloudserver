const assert = require('assert');
const async = require('async');
const crypto = require('crypto');
const { Readable } = require('stream');
const { errors, storage, versioning } = require('@scality/arsenal');
const sinon = require('sinon');
const { parseString } = require('xml2js');

const { bucketPut } = require('../../../lib/api/bucketPut');
const bucketPutVersioning = require('../../../lib/api/bucketPutVersioning');
const bucketPutPolicy = require('../../../lib/api/bucketPutPolicy');
const completeMultipartUpload = require('../../../lib/api/completeMultipartUpload');
const initiateMultipartUpload = require('../../../lib/api/initiateMultipartUpload');
const objectPut = require('../../../lib/api/objectPut');
const objectPutPart = require('../../../lib/api/objectPutPart');
const objectPutCopyPart = require('../../../lib/api/objectPutCopyPart');
const objectCopy = require('../../../lib/api/objectCopy');
const objectGet = require('../../../lib/api/objectGet');
const DummyRequest = require('../DummyRequest');
const { cleanup, DummyRequestLogger, makeAuthInfo, versioningTestUtils } = require('../helpers');
const mpuUtils = require('../utils/mpuUtils');
const metadata = require('../metadataswitch');
const { data } = require('../../../lib/data/wrapper');
const kms = require('../../../lib/kms/wrapper');
const constants = require('../../../constants');
const { objectLocationConstraintHeader } = constants;
const { algorithms } = require('../../../lib/api/apiUtils/integrity/validateChecksums');
const { fakeMetadataArchive } = require('../../functional/aws-node-sdk/test/utils/init');
const { config } = require('../../../lib/Config');

const { LOCATION_NAME_CRR } = require('../../constants');

const any = sinon.match.any;

const { ds } = storage.data.inMemory.datastore;

const log = new DummyRequestLogger();
const canonicalID = 'accessKey1';
const authInfo = makeAuthInfo(canonicalID);
const namespace = 'default';
const destBucketName = 'destbucketname';
const sourceBucketName = 'sourcebucketname';
const objectKey = 'objectName';
const originalputObjectMD = metadata.putObjectMD;

function _createBucketPutRequest(bucketName) {
    return new DummyRequest({
        bucketName,
        namespace,
        headers: { host: `${bucketName}.s3.amazonaws.com` },
        url: '/',
    });
}

function _createObjectCopyRequest(destBucketName, headers = {}) {
    const params = {
        bucketName: destBucketName,
        namespace,
        objectKey,
        headers,
        url: `/${destBucketName}/${objectKey}`,
        socket: {},
    };
    return new DummyRequest(params);
}

const putDestBucketRequest = _createBucketPutRequest(destBucketName);
const putSourceBucketRequest = _createBucketPutRequest(sourceBucketName);
const enableVersioningRequest = versioningTestUtils.createBucketPutVersioningReq(destBucketName, 'Enabled');
const suspendVersioningRequest = versioningTestUtils.createBucketPutVersioningReq(destBucketName, 'Suspended');
const objData = ['foo0', 'foo1', 'foo2'].map(str => Buffer.from(str, 'utf8'));

describe('objectCopy with versioning', () => {
    const testPutObjectRequests = objData
        .slice(0, 2)
        .map(data => versioningTestUtils.createPutObjectRequest(destBucketName, objectKey, data));
    testPutObjectRequests.push(versioningTestUtils.createPutObjectRequest(sourceBucketName, objectKey, objData[2]));

    before(done => {
        cleanup();
        sinon.spy(metadata, 'putObjectMD');
        async.series(
            [
                callback => bucketPut(authInfo, putDestBucketRequest, log, callback),
                callback => bucketPut(authInfo, putSourceBucketRequest, log, callback),
                // putting null version: put obj before versioning configured
                // in dest bucket
                callback => objectPut(authInfo, testPutObjectRequests[0], undefined, log, callback),
                callback => bucketPutVersioning(authInfo, enableVersioningRequest, log, callback),
                // put another version in dest bucket:
                callback => objectPut(authInfo, testPutObjectRequests[1], undefined, log, callback),
                callback => bucketPutVersioning(authInfo, suspendVersioningRequest, log, callback),
                // put source object in source bucket
                callback => objectPut(authInfo, testPutObjectRequests[2], undefined, log, callback),
            ],
            err => {
                if (err) {
                    return done(err);
                }
                versioningTestUtils.assertDataStoreValues(ds, objData);
                return done();
            },
        );
    });

    after(() => {
        metadata.putObjectMD.restore();
        cleanup();
    });

    it(
        'should delete null version when creating new null version, ' +
            'even when null version is not the latest version',
        done => {
            // will have another copy of last object in datastore after objectCopy
            const expectedValues = [undefined, objData[1], objData[2], objData[2]];
            const testObjectCopyRequest = _createObjectCopyRequest(destBucketName);
            objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, err => {
                assert.ifError(err, `Unexpected err: ${err}`);
                sinon.assert.calledWith(
                    metadata.putObjectMD.lastCall,
                    destBucketName,
                    objectKey,
                    sinon.match({ _data: { originOp: 's3:ObjectCreated:Copy' } }),
                    sinon.match.any,
                    sinon.match.any,
                    sinon.match.any,
                );
                setImmediate(() => {
                    versioningTestUtils.assertDataStoreValues(ds, expectedValues);
                    done();
                });
            });
        },
    );

    it('should not copy object with storage-class header not equal to STANDARD', done => {
        const testObjectCopyRequest = _createObjectCopyRequest(destBucketName);
        testObjectCopyRequest.headers['x-amz-storage-class'] = 'COLD';
        objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, err => {
            setImmediate(() => {
                assert.strictEqual(err.is.InvalidStorageClass, true);
                done();
            });
        });
    });

    it('should not set bucketOwnerId if requesting account owns dest bucket', done => {
        const testObjectCopyRequest = _createObjectCopyRequest(destBucketName);
        objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, err => {
            assert.ifError(err);
            sinon.assert.calledWith(
                metadata.putObjectMD.lastCall,
                destBucketName,
                objectKey,
                sinon.match({ _data: { bucketOwnerId: sinon.match.typeOf('undefined') } }),
                sinon.match.any,
                sinon.match.any,
                sinon.match.any,
            );
            done();
        });
    });

    it('should set bucketOwnerId if requesting account differs from dest bucket owner', done => {
        const authInfo2 = makeAuthInfo('accessKey2');
        const testObjectCopyRequest = _createObjectCopyRequest(destBucketName);
        const testPutSrcPolicyRequest = new DummyRequest({
            bucketName: sourceBucketName,
            namespace,
            headers: { host: `${sourceBucketName}.s3.amazonaws.com` },
            url: '/',
            socket: {},
            post: JSON.stringify({
                Version: '2012-10-17',
                Statement: [
                    {
                        Sid: 'AllowCrossAccountRead',
                        Effect: 'Allow',
                        Principal: { AWS: `arn:aws:iam::${authInfo2.shortid}:root` },
                        Action: ['s3:GetObject'],
                        Resource: [`arn:aws:s3:::${sourceBucketName}/*`],
                    },
                ],
            }),
        });
        const testPutDestPolicyRequest = new DummyRequest({
            bucketName: destBucketName,
            namespace,
            headers: { host: `${destBucketName}.s3.amazonaws.com` },
            url: '/',
            socket: {},
            post: JSON.stringify({
                Version: '2012-10-17',
                Statement: [
                    {
                        Sid: 'AllowCrossAccountWrite',
                        Effect: 'Allow',
                        Principal: { AWS: `arn:aws:iam::${authInfo2.shortid}:root` },
                        Action: ['s3:PutObject'],
                        Resource: [`arn:aws:s3:::${destBucketName}/*`],
                    },
                ],
            }),
        });
        bucketPutPolicy(authInfo, testPutSrcPolicyRequest, log, err => {
            assert.ifError(err);
            bucketPutPolicy(authInfo, testPutDestPolicyRequest, log, err => {
                assert.ifError(err);
                objectCopy(authInfo2, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, err => {
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        destBucketName,
                        objectKey,
                        sinon.match({ _data: { bucketOwnerId: authInfo.canonicalID } }),
                        sinon.match.any,
                        sinon.match.any,
                        sinon.match.any,
                    );
                    assert.ifError(err);
                    done();
                });
            });
        });
    });
});

describe('non-versioned objectCopy', () => {
    const testPutObjectRequest = versioningTestUtils.createPutObjectRequest(sourceBucketName, objectKey, objData[0]);
    const testPutDestObjectRequest = versioningTestUtils.createPutObjectRequest(destBucketName, objectKey, objData[1]);

    before(done => {
        cleanup();
        sinon.stub(metadata, 'putObjectMD').callsFake(originalputObjectMD);

        async.series(
            [
                callback => bucketPut(authInfo, putDestBucketRequest, log, callback),
                callback => bucketPut(authInfo, putSourceBucketRequest, log, callback),
                // put source object in source bucket
                callback => objectPut(authInfo, testPutObjectRequest, undefined, log, callback),
            ],
            err => {
                if (err) {
                    return done(err);
                }
                versioningTestUtils.assertDataStoreValues(ds, objData.slice(0, 1));
                return done();
            },
        );
    });

    after(() => {
        cleanup();
        sinon.restore();
    });

    const testObjectCopyRequest = _createObjectCopyRequest(destBucketName);

    it('should not leave orphans in data when overwriting a multipart upload', done => {
        mpuUtils.createMPU(namespace, destBucketName, objectKey, log, (err, testUploadId) => {
            assert.ifError(err);
            objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, err => {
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

    it('should not pass needOplogUpdate when creating object', done => {
        async.series(
            [
                next => objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, next),
                async () => {
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        destBucketName,
                        objectKey,
                        sinon.match({
                            _data: { originOp: 's3:ObjectCreated:Copy' },
                        }),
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
                next => objectPut(authInfo, testPutDestObjectRequest, undefined, log, next),
                next => objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, next),
                async () => {
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        destBucketName,
                        objectKey,
                        sinon.match({
                            _data: { originOp: 's3:ObjectCreated:Copy' },
                        }),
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
                next => objectPut(authInfo, testPutDestObjectRequest, undefined, log, next),
                next => fakeMetadataArchive(destBucketName, objectKey, undefined, archived, next),
                next => objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, next),
                async () => {
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        destBucketName,
                        objectKey,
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
                next => bucketPutVersioning(authInfo, suspendVersioningRequest, log, next),
                next => objectPut(authInfo, testPutDestObjectRequest, undefined, log, next),
                next => fakeMetadataArchive(destBucketName, objectKey, undefined, archived, next),
                next => objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, next),
                async () => {
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        destBucketName,
                        objectKey,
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

    it('should fail to copy object when setting a crr location as the locationConstraint', done => {
        const testObjectCopyRequest = _createObjectCopyRequest(destBucketName, {
            'x-amz-metadata-directive': 'REPLACE', // needed to take the locationConstraint into account
            [objectLocationConstraintHeader]: LOCATION_NAME_CRR,
        });

        async.series(
            [
                next => objectPut(authInfo, testPutDestObjectRequest, undefined, log, next),
                next => objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, next),
            ],
            err => {
                assert(err.is.InvalidArgument);
                done();
            },
        );
    });
});

[
    { header: 'cache-control', source: 'max-age=86400', replace: 'no-cache' },
    { header: 'content-disposition', source: 'attachment', replace: 'inline' },
    { header: 'content-language', source: 'en-US', replace: 'fr-FR' },
    // the source Content-Type is kept when REPLACE comes without one, whereas
    // AWS stores binary/octet-stream: see CLDSRV-1115
    { header: 'content-type', source: 'text/plain', replace: 'application/json', missing: 'text/plain' },
    { header: 'expires', source: 'Thu, 01 Dec 2033 16:00:00 GMT', replace: 'Fri, 02 Dec 2033 16:00:00 GMT' },
].forEach(({ header, source, replace, missing }) => {
    describe(`objectCopy ${header}`, () => {
        before(done => {
            cleanup();
            const testPutObjectRequest = versioningTestUtils.createPutObjectRequest(
                sourceBucketName,
                objectKey,
                objData[0],
            );
            testPutObjectRequest.headers[header] = source;
            async.series(
                [
                    callback => bucketPut(authInfo, putDestBucketRequest, log, callback),
                    callback => bucketPut(authInfo, putSourceBucketRequest, log, callback),
                    callback => objectPut(authInfo, testPutObjectRequest, undefined, log, callback),
                ],
                done,
            );
        });

        after(() => {
            cleanup();
        });

        [
            {
                desc: `keep the source ${header} with the COPY directive`,
                headers: {},
                expected: source,
            },
            {
                desc: `store the request ${header} with the REPLACE directive`,
                headers: { 'x-amz-metadata-directive': 'REPLACE', [header]: replace },
                expected: replace,
            },
            {
                desc: `set ${header} to ${missing} with the REPLACE directive and no header`,
                headers: { 'x-amz-metadata-directive': 'REPLACE' },
                expected: missing,
            },
        ].forEach(({ desc, headers, expected }) => {
            it(`should ${desc}`, done => {
                const testObjectCopyRequest = _createObjectCopyRequest(destBucketName, headers);
                objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, err => {
                    assert.ifError(err);
                    metadata.getObjectMD(destBucketName, objectKey, {}, log, (err, md) => {
                        assert.ifError(err);
                        assert.strictEqual(md[header], expected);
                        done();
                    });
                });
            });
        });
    });
});

describe('objectCopy overheadField', () => {
    beforeEach(done => {
        cleanup();
        sinon.stub(metadata, 'putObjectMD').callsFake(originalputObjectMD);
        async.series(
            [
                next => bucketPut(authInfo, putSourceBucketRequest, log, next),
                next => bucketPut(authInfo, putDestBucketRequest, log, next),
            ],
            done,
        );
    });

    afterEach(() => {
        sinon.restore();
        cleanup();
    });

    it('should pass overheadField to metadata.putObjectMD for a non-versioned request', done => {
        const testPutObjectRequest = versioningTestUtils.createPutObjectRequest(
            sourceBucketName,
            objectKey,
            objData[0],
        );
        const testObjectCopyRequest = _createObjectCopyRequest(destBucketName);
        objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
            assert.ifError(err);
            objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, err => {
                assert.ifError(err);
                sinon.assert.calledWith(
                    metadata.putObjectMD.lastCall,
                    destBucketName,
                    objectKey,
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
            sourceBucketName,
            objectKey,
            objData[0],
        );
        const testObjectCopyRequest = _createObjectCopyRequest(destBucketName);
        objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
            assert.ifError(err);
            bucketPutVersioning(authInfo, enableVersioningRequest, log, err => {
                assert.ifError(err);
                objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, err => {
                    assert.ifError(err);
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        destBucketName,
                        objectKey,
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
            sourceBucketName,
            objectKey,
            objData[0],
        );
        const testObjectCopyRequest = _createObjectCopyRequest(destBucketName);
        objectPut(authInfo, testPutObjectRequest, undefined, log, err => {
            assert.ifError(err);
            bucketPutVersioning(authInfo, suspendVersioningRequest, log, err => {
                assert.ifError(err);
                objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, err => {
                    assert.ifError(err);
                    sinon.assert.calledWith(
                        metadata.putObjectMD.lastCall,
                        destBucketName,
                        objectKey,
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
});

describe('objectCopy Content-Encoding', () => {
    before(done => {
        cleanup();
        // a value with a leftover separator, as stored before aws-chunked
        // removal was fixed
        const testPutObjectRequest = versioningTestUtils.createPutObjectRequest(
            sourceBucketName,
            objectKey,
            objData[0],
        );
        testPutObjectRequest.headers['content-encoding'] = 'gzip,';
        async.series(
            [
                callback => bucketPut(authInfo, putDestBucketRequest, log, callback),
                callback => bucketPut(authInfo, putSourceBucketRequest, log, callback),
                callback => objectPut(authInfo, testPutObjectRequest, undefined, log, callback),
            ],
            done,
        );
    });

    after(() => {
        cleanup();
    });

    [
        {
            desc: 'remove the leftover separator of the source with the COPY directive',
            headers: {},
            expected: 'gzip',
        },
        {
            desc: 'remove aws-chunked from the request value with the REPLACE directive',
            headers: { 'x-amz-metadata-directive': 'REPLACE', 'content-encoding': 'br,aws-chunked' },
            expected: 'br',
        },
        {
            desc: 'remove a leftover separator from the request value with the REPLACE directive',
            headers: { 'x-amz-metadata-directive': 'REPLACE', 'content-encoding': 'br,' },
            expected: 'br',
        },
    ].forEach(({ desc, headers, expected }) => {
        it(`should ${desc}`, done => {
            const testObjectCopyRequest = _createObjectCopyRequest(destBucketName, headers);
            objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, err => {
                assert.ifError(err);
                metadata.getObjectMD(destBucketName, objectKey, {}, log, (err, md) => {
                    assert.ifError(err);
                    assert.strictEqual(md['content-encoding'], expected);
                    done();
                });
            });
        });
    });
});

describe('objectCopy in ingestion bucket', () => {
    const dataClient = data.client;
    const prevDataImplName = data.implName;
    const prevConfigBackendsData = data.config.backends.data;
    const prevConfigLocationConstraints1Type = data.config.locationConstraints['us-east-1'].type;
    const prevConfigLocationConstraints2Type = data.config.locationConstraints['us-east-2'].type;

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

        // "mock" the data location, simulating a backend supporting server-side copy
        data.config.backends.data = 'multiple';
        data.config.locationConstraints['us-east-1'].type = 'aws_s3';
        data.config.locationConstraints['us-east-2'].type = 'aws_s3';
    });

    after(() => {
        data.switch(dataClient);
        data.implName = prevDataImplName;
        data.config.backends.data = prevConfigBackendsData;
        data.config.locationConstraints['us-east-1'].type = prevConfigLocationConstraints1Type;
        data.config.locationConstraints['us-east-2'].type = prevConfigLocationConstraints2Type;
    });

    const versionIDs = [];

    beforeEach(() => {
        cleanup();

        sinon.stub(dataClient, 'put').callsFake((writeStream, size, keyContext, reqUids, cb) => {
            const versionID = versioning.VersionID.encode(versioning.VersionID.generateVersionId('0', ''));
            versionIDs.push(versionID);
            cb(null, `${keyContext.bucketName}/${keyContext.objectKey}`, versionID, size, 'md5');
        });
    });

    afterEach(() => {
        sinon.restore();
    });

    const newPutIngestBucketRequest = location =>
        new DummyRequest({
            bucketName: destBucketName,
            namespace,
            headers: { host: `${destBucketName}.s3.amazonaws.com` },
            url: '/',
            post:
                '<?xml version="1.0" encoding="UTF-8"?>' +
                '<CreateBucketConfiguration ' +
                'xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
                `<LocationConstraint>${location}</LocationConstraint>` +
                '</CreateBucketConfiguration>',
        });
    const putSourceObjectRequest = versioningTestUtils.createPutObjectRequest(sourceBucketName, objectKey, objData[0]);
    const newPutObjectRequest = params => {
        const { location } = params || {};
        const r = _createObjectCopyRequest(destBucketName);
        if (location) {
            r.headers[objectLocationConstraintHeader] = location;

            // Need to 'replace' the metadata for the constraint to be taken into account
            r.headers['x-amz-metadata-directive'] = 'REPLACE';
        }
        return r;
    };

    it('should use the versionID from the backend', done => {
        const versionID = versioning.VersionID.encode(versioning.VersionID.generateVersionId('0', ''));
        dataClient.copyObject = sinon.stub().yields(null, objectKey, versionID);

        async.series(
            [
                next => bucketPut(authInfo, putSourceBucketRequest, log, next),
                next => bucketPut(authInfo, newPutIngestBucketRequest('us-east-1:ingest'), log, next),
                next => objectPut(authInfo, putSourceObjectRequest, undefined, log, next),
                next =>
                    objectCopy(
                        authInfo,
                        newPutObjectRequest(),
                        sourceBucketName,
                        objectKey,
                        undefined,
                        log,
                        (err, xml, headers) => {
                            assert.ifError(err);
                            assert.strictEqual(headers['x-amz-version-id'], versionID);
                            next();
                        },
                    ),
            ],
            done,
        );
    });

    it('should not use the versionID from the backend when writing in another location', done => {
        const versionID = versioning.VersionID.encode(versioning.VersionID.generateVersionId('0', ''));
        dataClient.copyObject = sinon.stub().yields(null, objectKey, versionID);

        const copyObjectRequest = newPutObjectRequest({ location: 'us-east-2' });
        async.series(
            [
                next => bucketPut(authInfo, putSourceBucketRequest, log, next),
                next => bucketPut(authInfo, newPutIngestBucketRequest('us-east-1:ingest'), log, next),
                next => objectPut(authInfo, putSourceObjectRequest, undefined, log, next),
                next =>
                    objectCopy(
                        authInfo,
                        copyObjectRequest,
                        sourceBucketName,
                        objectKey,
                        undefined,
                        log,
                        (err, xml, headers) => {
                            assert.ifError(err);
                            assert.notEqual(headers['x-amz-version-id'], versionID);
                            next();
                        },
                    ),
            ],
            done,
        );
    });

    it('should not use the versionID from the backend when it is not a valid versionID', done => {
        const versionID = undefined;
        dataClient.copyObject = sinon.stub().yields(null, objectKey, versionID);

        async.series(
            [
                next => bucketPut(authInfo, putSourceBucketRequest, log, next),
                next => bucketPut(authInfo, newPutIngestBucketRequest('us-east-1:ingest'), log, next),
                next => objectPut(authInfo, putSourceObjectRequest, undefined, log, next),
                next =>
                    objectCopy(
                        authInfo,
                        newPutObjectRequest(),
                        sourceBucketName,
                        objectKey,
                        undefined,
                        log,
                        (err, xml, headers) => {
                            assert.ifError(err);
                            assert.notEqual(headers['x-amz-version-id'], versionID);
                            next();
                        },
                    ),
            ],
            done,
        );
    });
});

describe('objectCopy with objectKeyByteLimit', () => {
    const originalObjectKeyByteLimit = config.objectKeyByteLimit;

    beforeEach(done => {
        cleanup();
        async.series(
            [
                next => bucketPut(authInfo, putDestBucketRequest, log, next),
                next => bucketPut(authInfo, putSourceBucketRequest, log, next),
                next =>
                    objectPut(
                        authInfo,
                        versioningTestUtils.createPutObjectRequest(sourceBucketName, objectKey, objData[0]),
                        undefined,
                        log,
                        next,
                    ),
            ],
            done,
        );
    });

    afterEach(() => {
        config.objectKeyByteLimit = originalObjectKeyByteLimit;
    });

    it('should reject destination object key longer than 915 bytes by default', done => {
        const longDestKey = 'a'.repeat(916);
        const testCopyObjectRequest = _createObjectCopyRequest(destBucketName);
        testCopyObjectRequest.objectKey = longDestKey;
        testCopyObjectRequest.url = `/${destBucketName}/${longDestKey}`;

        objectCopy(authInfo, testCopyObjectRequest, sourceBucketName, objectKey, undefined, log, err => {
            assert(err);
            assert.strictEqual(err.KeyTooLong, true);
            assert.match(err.description, /915/);
            done();
        });
    });

    it('should accept destination object key longer than 915 bytes with objectKeyByteLimit', done => {
        config.objectKeyByteLimit = 1024;

        const longDestKey = 'a'.repeat(1024);
        const testCopyObjectRequest = _createObjectCopyRequest(destBucketName);
        testCopyObjectRequest.objectKey = longDestKey;
        testCopyObjectRequest.url = `/${destBucketName}/${longDestKey}`;

        objectCopy(authInfo, testCopyObjectRequest, sourceBucketName, objectKey, undefined, log, (err, xml) => {
            assert.ifError(err);
            assert(xml);
            done();
        });
    });

    it('should reject destination object key exceeding objectKeyByteLimit', done => {
        config.objectKeyByteLimit = 1024;

        const longDestKey = 'a'.repeat(1025);
        const testCopyObjectRequest = _createObjectCopyRequest(destBucketName);
        testCopyObjectRequest.objectKey = longDestKey;
        testCopyObjectRequest.url = `/${destBucketName}/${longDestKey}`;

        objectCopy(authInfo, testCopyObjectRequest, sourceBucketName, objectKey, undefined, log, err => {
            assert(err);
            assert.strictEqual(err.KeyTooLong, true);
            assert.match(err.description, /1024/);
            done();
        });
    });
});

// Set or clear the source object's stored checksum directly in metadata.
function setSourceChecksum(checksum, cb) {
    metadata.getObjectMD(sourceBucketName, objectKey, {}, log, (err, md) => {
        if (err) {
            return cb(err);
        }
        if (checksum) {
            // eslint-disable-next-line no-param-reassign
            md.checksum = checksum;
        } else {
            // eslint-disable-next-line no-param-reassign
            delete md.checksum;
        }
        return metadata.putObjectMD(sourceBucketName, objectKey, md, {}, log, cb);
    });
}

// Truncate the source object to 0 bytes by clearing its data location and
// content-length. Lets a single beforeEach setup serve both non-empty and
// empty-source tests without rebuilding the bucket each time.
function setSourceEmptyBody(cb) {
    metadata.getObjectMD(sourceBucketName, objectKey, {}, log, (err, md) => {
        if (err) {
            return cb(err);
        }
        // eslint-disable-next-line no-param-reassign
        md.location = null;
        // eslint-disable-next-line no-param-reassign
        md['content-length'] = 0;
        return metadata.putObjectMD(sourceBucketName, objectKey, md, {}, log, cb);
    });
}

const escapeRegExp = str => str.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
function assertXmlContains(xml, substr, message) {
    assert.match(xml, new RegExp(escapeRegExp(substr)), message);
}

// Builds the objectCopy callback that asserts a successful FULL_OBJECT recompute:
// response XML and destination metadata both carry the expected algo and digest.
function assertRecomputed(algo, xmlTag, expectedDigest, done) {
    return (err, xml) => {
        assert.ifError(err);
        assertXmlContains(
            xml,
            `<${xmlTag}>${expectedDigest}</${xmlTag}>`,
            `XML should contain ${xmlTag}=${expectedDigest}`,
        );
        assertXmlContains(
            xml,
            '<ChecksumType>FULL_OBJECT</ChecksumType>',
            'XML should contain ChecksumType FULL_OBJECT',
        );
        metadata.getObjectMD(destBucketName, objectKey, {}, log, (err, md) => {
            assert.ifError(err);
            assert(md.checksum, 'destination should have a checksum');
            assert.strictEqual(md.checksum.checksumAlgorithm, algo);
            assert.strictEqual(md.checksum.checksumValue, expectedDigest);
            assert.strictEqual(md.checksum.checksumType, 'FULL_OBJECT');
            done();
        });
    };
}

describe('objectCopy checksum propagation', () => {
    beforeEach(done => {
        cleanup();
        async.series(
            [
                next => bucketPut(authInfo, putDestBucketRequest, log, next),
                next => bucketPut(authInfo, putSourceBucketRequest, log, next),
                next =>
                    objectPut(
                        authInfo,
                        versioningTestUtils.createPutObjectRequest(sourceBucketName, objectKey, objData[0]),
                        undefined,
                        log,
                        next,
                    ),
            ],
            done,
        );
    });

    afterEach(() => {
        sinon.restore();
        cleanup();
    });

    const algorithmFixtures = [
        { algo: 'crc32', header: 'CRC32', xmlTag: 'ChecksumCRC32', value: 'AAAAAA==' },
        { algo: 'crc32c', header: 'CRC32C', xmlTag: 'ChecksumCRC32C', value: 'AAAAAA==' },
        { algo: 'crc64nvme', header: 'CRC64NVME', xmlTag: 'ChecksumCRC64NVME', value: 'AAAAAAAAAAA=' },
        { algo: 'sha1', header: 'SHA1', xmlTag: 'ChecksumSHA1', value: 'AAAAAAAAAAAAAAAAAAAAAAAAAAA=' },
        {
            algo: 'sha256',
            header: 'SHA256',
            xmlTag: 'ChecksumSHA256',
            value: 'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=',
        },
    ];

    algorithmFixtures.forEach(({ algo, header, xmlTag, value }) => {
        const sourceChecksum = {
            checksumAlgorithm: algo,
            checksumValue: value,
            checksumType: 'FULL_OBJECT',
        };

        function assertPropagated(xml, cb) {
            assertXmlContains(xml, `<${xmlTag}>${value}</${xmlTag}>`, `XML should contain ${xmlTag}`);
            assertXmlContains(xml, '<ChecksumType>FULL_OBJECT</ChecksumType>', 'XML should contain ChecksumType');
            metadata.getObjectMD(destBucketName, objectKey, {}, log, (err, md) => {
                assert.ifError(err);
                assert(md.checksum, 'destination should have a checksum');
                assert.strictEqual(md.checksum.checksumAlgorithm, algo);
                assert.strictEqual(md.checksum.checksumValue, value);
                assert.strictEqual(md.checksum.checksumType, 'FULL_OBJECT');
                cb();
            });
        }

        it(`should propagate a FULL_OBJECT ${algo} checksum from source to destination`, done => {
            setSourceChecksum(sourceChecksum, err => {
                assert.ifError(err);
                const req = _createObjectCopyRequest(destBucketName);
                objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, (err, xml) => {
                    assert.ifError(err);
                    assertPropagated(xml, done);
                });
            });
        });

        it(`should propagate when x-amz-checksum-algorithm matches source ${algo} algorithm`, done => {
            setSourceChecksum(sourceChecksum, err => {
                assert.ifError(err);
                const req = _createObjectCopyRequest(destBucketName, {
                    'x-amz-checksum-algorithm': header,
                });
                objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, (err, xml) => {
                    assert.ifError(err);
                    assertPropagated(xml, done);
                });
            });
        });
    });

    it('should default to CRC64NVME when source has no checksum and no algorithm is requested', done => {
        setSourceChecksum(null, err => {
            if (err) {
                return done(err);
            }
            return Promise.resolve(algorithms.crc64nvme.digest(objData[0])).then(expectedDigest => {
                const req = _createObjectCopyRequest(destBucketName);
                objectCopy(
                    authInfo,
                    req,
                    sourceBucketName,
                    objectKey,
                    undefined,
                    log,
                    assertRecomputed('crc64nvme', 'ChecksumCRC64NVME', expectedDigest, done),
                );
            }, done);
        });
    });
});

describe('objectCopy checksum recompute', () => {
    beforeEach(done => {
        cleanup();
        async.series(
            [
                next => bucketPut(authInfo, putDestBucketRequest, log, next),
                next => bucketPut(authInfo, putSourceBucketRequest, log, next),
                next =>
                    objectPut(
                        authInfo,
                        versioningTestUtils.createPutObjectRequest(sourceBucketName, objectKey, objData[0]),
                        undefined,
                        log,
                        next,
                    ),
            ],
            done,
        );
    });

    afterEach(() => {
        sinon.restore();
        cleanup();
    });

    const recomputeFixtures = [
        { algo: 'crc32', header: 'CRC32', xmlTag: 'ChecksumCRC32' },
        { algo: 'crc32c', header: 'CRC32C', xmlTag: 'ChecksumCRC32C' },
        { algo: 'crc64nvme', header: 'CRC64NVME', xmlTag: 'ChecksumCRC64NVME' },
        { algo: 'sha1', header: 'SHA1', xmlTag: 'ChecksumSHA1' },
        { algo: 'sha256', header: 'SHA256', xmlTag: 'ChecksumSHA256' },
    ];

    recomputeFixtures.forEach(({ algo, header, xmlTag }) => {
        it(`should recompute ${algo} when x-amz-checksum-algorithm differs from source`, done => {
            // Seed source with a different algorithm so the request forces a recompute.
            // crc32 ↔ sha256 swap covers both pivots.
            const sourceAlgo = algo === 'crc32' ? 'sha256' : 'crc32';
            const sourceValue = sourceAlgo === 'crc32' ? 'AAAAAA==' : '47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=';
            setSourceChecksum(
                {
                    checksumAlgorithm: sourceAlgo,
                    checksumValue: sourceValue,
                    checksumType: 'FULL_OBJECT',
                },
                err => {
                    if (err) {
                        return done(err);
                    }
                    return Promise.resolve(algorithms[algo].digest(objData[0])).then(expectedDigest => {
                        const req = _createObjectCopyRequest(destBucketName, {
                            'x-amz-checksum-algorithm': header,
                        });
                        objectCopy(
                            authInfo,
                            req,
                            sourceBucketName,
                            objectKey,
                            undefined,
                            log,
                            assertRecomputed(algo, xmlTag, expectedDigest, done),
                        );
                    }, done);
                },
            );
        });

        // CRC64NVME cannot be used as COMPOSITE (AWS rejects it at MPU init); only test
        // the COMPOSITE-source path for the four other algorithms.
        if (algo !== 'crc64nvme') {
            it(`should recompute ${algo} when source is COMPOSITE and no algorithm requested`, done => {
                setSourceChecksum(
                    {
                        checksumAlgorithm: algo,
                        // valid-shape placeholder; the test does not depend on the source value
                        // matching the body — only on the destination digest being recomputed.
                        checksumValue: 'BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBA=',
                        checksumType: 'COMPOSITE',
                    },
                    err => {
                        if (err) {
                            return done(err);
                        }
                        return Promise.resolve(algorithms[algo].digest(objData[0])).then(expectedDigest => {
                            const req = _createObjectCopyRequest(destBucketName);
                            objectCopy(
                                authInfo,
                                req,
                                sourceBucketName,
                                objectKey,
                                undefined,
                                log,
                                assertRecomputed(algo, xmlTag, expectedDigest, done),
                            );
                        }, done);
                    },
                );
            });

            it(`should recompute ${algo} when source is COMPOSITE and different algorithm requested`, done => {
                // Force a recompute by both source-type (COMPOSITE) and algo mismatch.
                // Seed source with sha256 COMPOSITE so the requested algo always differs.
                const sourceAlgo = algo === 'sha256' ? 'sha1' : 'sha256';
                const sourceValue =
                    sourceAlgo === 'sha1'
                        ? 'AAAAAAAAAAAAAAAAAAAAAAAAAAA='
                        : '47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=';
                setSourceChecksum(
                    {
                        checksumAlgorithm: sourceAlgo,
                        checksumValue: sourceValue,
                        checksumType: 'COMPOSITE',
                    },
                    err => {
                        if (err) {
                            return done(err);
                        }
                        return Promise.resolve(algorithms[algo].digest(objData[0])).then(expectedDigest => {
                            const req = _createObjectCopyRequest(destBucketName, {
                                'x-amz-checksum-algorithm': header,
                            });
                            objectCopy(
                                authInfo,
                                req,
                                sourceBucketName,
                                objectKey,
                                undefined,
                                log,
                                assertRecomputed(algo, xmlTag, expectedDigest, done),
                            );
                        }, done);
                    },
                );
            });
        }

        it(`should compute ${algo} when source has no checksum and algorithm is requested`, done => {
            setSourceChecksum(null, err => {
                if (err) {
                    return done(err);
                }
                return Promise.resolve(algorithms[algo].digest(objData[0])).then(expectedDigest => {
                    const req = _createObjectCopyRequest(destBucketName, {
                        'x-amz-checksum-algorithm': header,
                    });
                    objectCopy(
                        authInfo,
                        req,
                        sourceBucketName,
                        objectKey,
                        undefined,
                        log,
                        assertRecomputed(algo, xmlTag, expectedDigest, done),
                    );
                }, done);
            });
        });
    });

    it('should recompute the checksum across all parts of a multi-part source', done => {
        const partA = Buffer.from('part-a-bytes', 'utf8');
        const partB = Buffer.from('part-b-bytes-longer', 'utf8');
        const fullBody = Buffer.concat([partA, partB]);
        const parts = { 'mpart-a': partA, 'mpart-b': partB };
        sinon.stub(data, 'get').callsFake((info, _response, _l, cb) => {
            const buf = parts[info.key];
            return cb(null, Readable.from(buf));
        });
        metadata.getObjectMD(sourceBucketName, objectKey, {}, log, (err, md) => {
            assert.ifError(err);
            // eslint-disable-next-line no-param-reassign
            md.location = [
                { key: 'mpart-a', dataStoreName: 'us-east-1', size: partA.length, start: 0 },
                { key: 'mpart-b', dataStoreName: 'us-east-1', size: partB.length, start: partA.length },
            ];
            // eslint-disable-next-line no-param-reassign
            md['content-length'] = fullBody.length;
            metadata.putObjectMD(sourceBucketName, objectKey, md, {}, log, err => {
                assert.ifError(err);
                Promise.resolve(algorithms.sha256.digest(fullBody)).then(
                    expectedDigest => {
                        const req = _createObjectCopyRequest(destBucketName, {
                            'x-amz-checksum-algorithm': 'SHA256',
                        });
                        objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, (err, xml) => {
                            assertRecomputed('sha256', 'ChecksumSHA256', expectedDigest, done)(err, xml);
                        });
                    },
                    err => {
                        done(err);
                    },
                );
            });
        });
    });

    it('should recompute the checksum and encrypt the destination when SSE is requested', done => {
        // Recompute path must create a cipher bundle via kms when SSE is configured.
        // Confirm the cipher bundle is forwarded to data.put and the checksum is
        // still over the cleartext bytes.
        const cipherBundleSpy = sinon.spy(kms, 'createCipherBundle');
        const dataPutSpy = sinon.spy(data, 'put');
        Promise.resolve(algorithms.sha256.digest(objData[0])).then(expectedDigest => {
            const req = _createObjectCopyRequest(destBucketName, {
                'x-amz-checksum-algorithm': 'SHA256',
                'x-amz-server-side-encryption': 'AES256',
            });
            objectCopy(
                authInfo,
                req,
                sourceBucketName,
                objectKey,
                undefined,
                log,
                assertRecomputed('sha256', 'ChecksumSHA256', expectedDigest, err => {
                    if (err) {
                        return done(err);
                    }
                    try {
                        assert(cipherBundleSpy.calledOnce, 'kms.createCipherBundle should be called once');
                        const sseConfig = cipherBundleSpy.firstCall.args[0];
                        assert.strictEqual(sseConfig.algorithm, 'AES256');
                        // The data.put call that consumed the checksum stream
                        // (size > 0) should have received a non-null cipherBundle.
                        const recomputePut = dataPutSpy.getCalls().find(call => call.args[1] !== null);
                        assert(recomputePut, 'expected at least one data.put with a real stream');
                        assert(recomputePut.args[0], 'cipherBundle should be non-null for SSE recompute');
                        return done();
                    } catch (e) {
                        return done(e);
                    }
                }),
            );
        }, done);
    });

    it('should store a part-prefixed dataStoreETag on the recomputed destination location', done => {
        // The recompute path writes the destination through data.put, which
        // does not return a dataStoreETag; it must be filled in from the MD5
        // of the streamed bytes, prefixed like createAndStoreObject does.
        const expectedMD5 = crypto.createHash('md5').update(objData[0]).digest('hex');
        const req = _createObjectCopyRequest(destBucketName, {
            'x-amz-checksum-algorithm': 'SHA256',
        });
        objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, err => {
            assert.ifError(err);
            metadata.getObjectMD(destBucketName, objectKey, {}, log, (err, md) => {
                assert.ifError(err);
                assert.strictEqual(
                    md.location[0].dataStoreETag,
                    `1:${expectedMD5}`,
                    'recomputed destination location should carry a 1:-prefixed MD5 dataStoreETag',
                );
                done();
            });
        });
    });

    it('should reject an unknown x-amz-checksum-algorithm value with InvalidRequest', done => {
        const req = _createObjectCopyRequest(destBucketName, {
            'x-amz-checksum-algorithm': 'GARBAGE',
        });
        objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, err => {
            assert(err);
            assert.strictEqual(err.message, 'InvalidRequest');
            done();
        });
    });
    it('should recompute checksum on an Azure source via the per-part PassThrough path', done => {
        // The mem backend's data.get returns a Readable; Azure backend's data.get
        // instead writes part bytes into the response writable. Stub data.get for
        // Azure-flagged parts so the test exercises the Azure branch end-to-end
        // without a real Azure backend.
        const originalGet = data.get;
        sinon.stub(data, 'get').callsFake((info, response, l, cb) => {
            if (info?.dataStoreType === 'azure') {
                // Simulate Azure: write the (already-known) source bytes to the
                // provided writable, end it, and hand it back.
                setImmediate(() => {
                    response.write(objData[0]);
                    response.end();
                    cb(null, response);
                });
                return;
            }
            originalGet.call(data, info, response, l, cb);
        });
        metadata.getObjectMD(sourceBucketName, objectKey, {}, log, (err, md) => {
            assert.ifError(err);
            // eslint-disable-next-line no-param-reassign
            md.location = [{ ...md.location[0], dataStoreType: 'azure' }];
            metadata.putObjectMD(sourceBucketName, objectKey, md, {}, log, err => {
                assert.ifError(err);
                Promise.resolve(algorithms.sha256.digest(objData[0])).then(
                    expectedDigest => {
                        const req = _createObjectCopyRequest(destBucketName, {
                            'x-amz-checksum-algorithm': 'SHA256',
                        });
                        objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, (err, xml) => {
                            assertRecomputed('sha256', 'ChecksumSHA256', expectedDigest, done)(err, xml);
                        });
                    },
                    err => {
                        done(err);
                    },
                );
            });
        });
    });

    const copyToSelfFixtures = [
        { algo: 'crc32', header: 'CRC32', xmlTag: 'ChecksumCRC32' },
        { algo: 'crc32c', header: 'CRC32C', xmlTag: 'ChecksumCRC32C' },
        { algo: 'crc64nvme', header: 'CRC64NVME', xmlTag: 'ChecksumCRC64NVME' },
        { algo: 'sha1', header: 'SHA1', xmlTag: 'ChecksumSHA1' },
        { algo: 'sha256', header: 'SHA256', xmlTag: 'ChecksumSHA256' },
    ];

    copyToSelfFixtures.forEach(({ algo, header, xmlTag }) => {
        it(`should compute the ${algo} checksum on copy-to-self without rewriting data`, done => {
            const dataPutSpy = sinon.spy(data, 'put');
            const batchDeleteSpy = sinon.spy(data, 'batchDelete');
            metadata.getObjectMD(sourceBucketName, objectKey, {}, log, (err, srcMd) => {
                assert.ifError(err);
                const sourceLocation = srcMd.location;
                Promise.resolve(algorithms[algo].digest(objData[0])).then(expectedDigest => {
                    const req = new DummyRequest({
                        bucketName: sourceBucketName,
                        namespace,
                        objectKey,
                        headers: {
                            'x-amz-checksum-algorithm': header,
                            'x-amz-metadata-directive': 'REPLACE',
                        },
                        url: `/${sourceBucketName}/${objectKey}`,
                        socket: {},
                    });
                    objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, (err, xml) => {
                        assert.ifError(err);
                        assert(!dataPutSpy.called, 'data.put should NOT be called');
                        assert(!batchDeleteSpy.called, 'data.batchDelete should NOT be called');
                        assertXmlContains(
                            xml,
                            `<${xmlTag}>${expectedDigest}</${xmlTag}>`,
                            'response XML should carry the new checksum',
                        );
                        metadata.getObjectMD(sourceBucketName, objectKey, {}, log, (err, md) => {
                            assert.ifError(err);
                            assert.deepStrictEqual(
                                md.location.map(l => l.key),
                                sourceLocation.map(l => l.key),
                                'data location keys should be reused',
                            );
                            assert.strictEqual(md.checksum.checksumAlgorithm, algo);
                            assert.strictEqual(md.checksum.checksumValue, expectedDigest);
                            assert.strictEqual(md.checksum.checksumType, 'FULL_OBJECT');
                            done();
                        });
                    });
                }, done);
            });
        });
    });

    const compositeFixtures = [
        { algo: 'crc32', xmlTag: 'ChecksumCRC32' },
        { algo: 'crc32c', xmlTag: 'ChecksumCRC32C' },
        { algo: 'sha1', xmlTag: 'ChecksumSHA1' },
        { algo: 'sha256', xmlTag: 'ChecksumSHA256' },
    ];

    compositeFixtures.forEach(({ algo, xmlTag }) => {
        it(`should recompute a FULL_OBJECT ${algo} checksum on copy-to-self of a COMPOSITE (MPU) source`, done => {
            // A copy of an MPU/COMPOSITE source must never preserve the COMPOSITE
            // checksum: it is recomputed as FULL_OBJECT (algorithm carried over),
            // reusing the data location.
            const dataPutSpy = sinon.spy(data, 'put');
            const batchDeleteSpy = sinon.spy(data, 'batchDelete');
            setSourceChecksum(
                {
                    checksumAlgorithm: algo,
                    // placeholder COMPOSITE value, distinct from the FULL_OBJECT digest
                    checksumValue: 'BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBA=',
                    checksumType: 'COMPOSITE',
                },
                err => {
                    assert.ifError(err);
                    Promise.resolve(algorithms[algo].digest(objData[0])).then(expectedDigest => {
                        const req = new DummyRequest({
                            bucketName: sourceBucketName,
                            namespace,
                            objectKey,
                            headers: { 'x-amz-metadata-directive': 'REPLACE' },
                            url: `/${sourceBucketName}/${objectKey}`,
                            socket: {},
                        });
                        objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, (err, xml) => {
                            assert.ifError(err);
                            assert(!dataPutSpy.called, 'data.put should NOT be called (location reused)');
                            assert(!batchDeleteSpy.called, 'data.batchDelete should NOT be called');
                            assertXmlContains(
                                xml,
                                `<${xmlTag}>${expectedDigest}</${xmlTag}>`,
                                'response XML should carry the recomputed FULL_OBJECT digest',
                            );
                            assertXmlContains(
                                xml,
                                '<ChecksumType>FULL_OBJECT</ChecksumType>',
                                'response XML must say FULL_OBJECT, never COMPOSITE',
                            );
                            metadata.getObjectMD(sourceBucketName, objectKey, {}, log, (err, md) => {
                                assert.ifError(err);
                                assert.strictEqual(
                                    md.checksum.checksumType,
                                    'FULL_OBJECT',
                                    'stored checksum must be FULL_OBJECT, never COMPOSITE',
                                );
                                assert.strictEqual(md.checksum.checksumAlgorithm, algo);
                                assert.strictEqual(
                                    md.checksum.checksumValue,
                                    expectedDigest,
                                    'value must be the recomputed FULL_OBJECT digest, not the source COMPOSITE value',
                                );
                                done();
                            });
                        });
                    }, done);
                },
            );
        });
    });

    it('should still PUT on copy-to-self when versioning is enabled (no metadata-only shortcut)', done => {
        // Versioned copies produce a new version-id; the metadata-only path
        // is skipped so the new version gets its own data write.
        const enableVersioning = versioningTestUtils.createBucketPutVersioningReq(sourceBucketName, 'Enabled');
        bucketPutVersioning(authInfo, enableVersioning, log, err => {
            assert.ifError(err);
            const dataPutSpy = sinon.spy(data, 'put');
            const req = new DummyRequest({
                bucketName: sourceBucketName,
                namespace,
                objectKey,
                headers: {
                    'x-amz-checksum-algorithm': 'SHA256',
                    'x-amz-metadata-directive': 'REPLACE',
                },
                url: `/${sourceBucketName}/${objectKey}`,
                socket: {},
            });
            objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, err => {
                assert.ifError(err);
                assert(dataPutSpy.called, 'data.put should be called because versioning forces a new version write');
                done();
            });
        });
    });
});
describe('objectCopy checksum recompute on external backends', () => {
    const prevConfigBackendsData = data.config.backends.data;
    const prevConfigLocationConstraint = data.config.locationConstraints['us-east-1'].type;
    const prevConfigLocationConstraint2 = data.config.locationConstraints['us-east-2'].type;

    before(() => {
        data.config.backends.data = 'multiple';
        data.config.locationConstraints['us-east-1'].type = 'aws_s3';
        data.config.locationConstraints['us-east-2'].type = 'aws_s3';
    });

    after(() => {
        data.config.backends.data = prevConfigBackendsData;
        data.config.locationConstraints['us-east-1'].type = prevConfigLocationConstraint;
        data.config.locationConstraints['us-east-2'].type = prevConfigLocationConstraint2;
    });

    beforeEach(done => {
        cleanup();
        async.series(
            [
                next => bucketPut(authInfo, putDestBucketRequest, log, next),
                next => bucketPut(authInfo, putSourceBucketRequest, log, next),
                next =>
                    objectPut(
                        authInfo,
                        versioningTestUtils.createPutObjectRequest(sourceBucketName, objectKey, objData[0]),
                        undefined,
                        log,
                        next,
                    ),
            ],
            done,
        );
    });

    afterEach(() => {
        sinon.restore();
        cleanup();
    });

    it('should recompute the checksum on a cross-key copy on an external backend', done => {
        // A recompute streams the source through CloudServer (GET + PUT) and
        // writes a FULL_OBJECT checksum on the destination.
        const copyObjectSpy = sinon.spy(data, 'copyObject');
        Promise.resolve(algorithms.sha256.digest(objData[0])).then(expectedDigest => {
            const req = _createObjectCopyRequest(destBucketName, {
                'x-amz-checksum-algorithm': 'SHA256',
            });
            objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, (err, xml) => {
                assert.ifError(err);
                assert(!copyObjectSpy.called, 'data.copyObject should NOT be called (recompute streams instead)');
                assertXmlContains(
                    xml,
                    `<ChecksumSHA256>${expectedDigest}</ChecksumSHA256>`,
                    'response XML should carry the recomputed checksum',
                );
                metadata.getObjectMD(destBucketName, objectKey, {}, log, (err, md) => {
                    assert.ifError(err);
                    assert.strictEqual(md.checksum.checksumType, 'FULL_OBJECT');
                    assert.strictEqual(md.checksum.checksumAlgorithm, 'sha256');
                    assert.strictEqual(md.checksum.checksumValue, expectedDigest);
                    done();
                });
            });
        }, done);
    });

    it('should recompute the checksum on a cross-location copy within the same external backend type', done => {
        // AWS S3 us-east-1 -> us-east-2: the bytes stream through CloudServer and a FULL_OBJECT checksum is written.
        const copyObjectSpy = sinon.spy(data, 'copyObject');
        Promise.resolve(algorithms.sha256.digest(objData[0])).then(expectedDigest => {
            const req = _createObjectCopyRequest(destBucketName, {
                'x-amz-checksum-algorithm': 'SHA256',
                'x-amz-metadata-directive': 'REPLACE',
                'x-amz-meta-scal-location-constraint': 'us-east-2',
            });
            objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, (err, xml) => {
                assert.ifError(err);
                assert(!copyObjectSpy.called, 'data.copyObject should NOT be called (recompute streams instead)');
                assertXmlContains(
                    xml,
                    `<ChecksumSHA256>${expectedDigest}</ChecksumSHA256>`,
                    'response XML should carry the recomputed checksum',
                );
                done();
            });
        }, done);
    });

    it('should recompute the checksum in place on copy-to-self for an external backend', done => {
        // Copy-to-self reuses the data location (no PUT) but GETs the bytes to
        // recompute the checksum, written as FULL_OBJECT.
        const copyObjectSpy = sinon.spy(data, 'copyObject');
        const dataPutSpy = sinon.spy(data, 'put');
        Promise.resolve(algorithms.sha256.digest(objData[0])).then(expectedDigest => {
            const req = new DummyRequest({
                bucketName: sourceBucketName,
                namespace,
                objectKey,
                headers: {
                    'x-amz-checksum-algorithm': 'SHA256',
                    'x-amz-metadata-directive': 'REPLACE',
                },
                url: `/${sourceBucketName}/${objectKey}`,
                socket: {},
            });
            objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, (err, xml) => {
                assert.ifError(err);
                assert(!copyObjectSpy.called, 'data.copyObject should NOT be called (location reused)');
                assert(!dataPutSpy.called, 'data.put should NOT be called (location reused)');
                assertXmlContains(
                    xml,
                    `<ChecksumSHA256>${expectedDigest}</ChecksumSHA256>`,
                    'response XML should carry the recomputed checksum',
                );
                metadata.getObjectMD(sourceBucketName, objectKey, {}, log, (err, md) => {
                    assert.ifError(err);
                    assert.strictEqual(md.checksum.checksumType, 'FULL_OBJECT');
                    assert.strictEqual(md.checksum.checksumValue, expectedDigest);
                    done();
                });
            });
        }, done);
    });
});

describe('objectCopy of encrypted data on an external backend', () => {
    const plaintext = Buffer.from('encrypted-on-the-backend', 'utf8');
    const copyKey = 'copyName';
    const backendCopyKeys = [];

    beforeEach(done => {
        cleanup();
        sinon.replace(data.config.backends, 'data', 'multiple');
        sinon.replace(data.config.locationConstraints['us-east-1'], 'type', 'aws_s3');
        // Copies the stored bytes as they are, as the backend's own copy does.
        data.client.copyObject = sinon.fake(
            (request, destLocationConstraintName, sourceKey, sourceLocationConstraintName, params, conf, log, cb) => {
                const key = `backend-copy-of-${sourceKey}`;
                ds[key] = { value: ds[sourceKey].value };
                backendCopyKeys.push(key);
                cb(null, { key, dataStoreName: destLocationConstraintName, dataStoreType: 'aws_s3' });
            },
        );
        async.series(
            [
                next => bucketPut(authInfo, putDestBucketRequest, log, next),
                next =>
                    objectPut(
                        authInfo,
                        new DummyRequest(
                            {
                                bucketName: destBucketName,
                                namespace,
                                objectKey,
                                headers: { 'x-amz-server-side-encryption': 'aws:kms' },
                                url: `/${destBucketName}/${objectKey}`,
                            },
                            plaintext,
                        ),
                        undefined,
                        log,
                        next,
                    ),
            ],
            done,
        );
    });

    afterEach(() => {
        sinon.restore();
        delete data.client.copyObject;
        backendCopyKeys.splice(0).forEach(key => delete ds[key]);
        cleanup();
    });

    function copyWithoutEncryption(destKey, cb, sourceKey = objectKey) {
        const request = new DummyRequest({
            bucketName: destBucketName,
            namespace,
            objectKey: destKey,
            headers: { 'x-amz-metadata-directive': 'REPLACE' },
            url: `/${destBucketName}/${destKey}`,
            socket: {},
        });
        return objectCopy(authInfo, request, destBucketName, sourceKey, undefined, log, err => cb(err));
    }

    function assertStoredUnencrypted(key, cb) {
        return metadata.getObjectMD(destBucketName, key, {}, log, (err, md) => {
            if (err) {
                return cb(err);
            }
            assert.strictEqual(md['x-amz-server-side-encryption'], '');
            md.location.forEach(location => {
                assert.strictEqual(location.cipheredDataKey, undefined);
                assert.deepStrictEqual(ds[location.key].value, plaintext);
            });
            return cb();
        });
    }

    it('should decrypt the data on a copy without encryption to another key in the same bucket', done => {
        async.series(
            [next => copyWithoutEncryption(copyKey, next), next => assertStoredUnencrypted(copyKey, next)],
            done,
        );
    });

    it('should decrypt the data on a self-copy without encryption', done => {
        async.series(
            [next => copyWithoutEncryption(objectKey, next), next => assertStoredUnencrypted(objectKey, next)],
            done,
        );
    });

    it('should let the backend copy unencrypted data', done => {
        const plainKey = 'plainName';
        async.series(
            [
                next =>
                    objectPut(
                        authInfo,
                        versioningTestUtils.createPutObjectRequest(destBucketName, plainKey, plaintext),
                        undefined,
                        log,
                        next,
                    ),
                next => copyWithoutEncryption(copyKey, next, plainKey),
            ],
            err => {
                assert.ifError(err);
                assert(data.client.copyObject.calledOnce);
                done();
            },
        );
    });

    it('should decrypt the data without storing a checksum when checksums are turned off', done => {
        sinon.replace(config, 'integrityChecks', { enabled: false });
        async.series(
            [
                next => copyWithoutEncryption(copyKey, next),
                next => assertStoredUnencrypted(copyKey, next),
                next =>
                    metadata.getObjectMD(destBucketName, copyKey, {}, log, (err, md) => {
                        assert.strictEqual(md.checksum, undefined);
                        next(err);
                    }),
            ],
            done,
        );
    });
});

describe('objectCopy checksum recompute on 0-byte source', () => {
    beforeEach(done => {
        cleanup();
        async.series(
            [
                next => bucketPut(authInfo, putDestBucketRequest, log, next),
                next => bucketPut(authInfo, putSourceBucketRequest, log, next),
                next =>
                    objectPut(
                        authInfo,
                        versioningTestUtils.createPutObjectRequest(sourceBucketName, objectKey, objData[0]),
                        undefined,
                        log,
                        next,
                    ),
                // Truncate the source to 0 bytes (no data location, content-length 0).
                // Matches the AWS behavior we're exercising: empty source + recompute.
                next => setSourceEmptyBody(next),
            ],
            done,
        );
    });

    afterEach(() => {
        sinon.restore();
        cleanup();
    });

    const recomputeFixtures = [
        { algo: 'crc32', header: 'CRC32', xmlTag: 'ChecksumCRC32' },
        { algo: 'crc32c', header: 'CRC32C', xmlTag: 'ChecksumCRC32C' },
        { algo: 'crc64nvme', header: 'CRC64NVME', xmlTag: 'ChecksumCRC64NVME' },
        { algo: 'sha1', header: 'SHA1', xmlTag: 'ChecksumSHA1' },
        { algo: 'sha256', header: 'SHA256', xmlTag: 'ChecksumSHA256' },
    ];

    recomputeFixtures.forEach(({ algo, header, xmlTag }) => {
        it(`should compute empty-bytes ${algo} digest when source has no checksum`, done => {
            setSourceChecksum(null, err => {
                if (err) {
                    return done(err);
                }
                return Promise.resolve(algorithms[algo].digest(Buffer.alloc(0))).then(expectedDigest => {
                    const req = _createObjectCopyRequest(destBucketName, {
                        'x-amz-checksum-algorithm': header,
                    });
                    objectCopy(
                        authInfo,
                        req,
                        sourceBucketName,
                        objectKey,
                        undefined,
                        log,
                        assertRecomputed(algo, xmlTag, expectedDigest, done),
                    );
                }, done);
            });
        });
    });

    it('should recompute empty-bytes digest on COMPOSITE 0-byte source (no algo header)', done => {
        // COMPOSITE source forces recompute even with no algorithm header.
        // Use sha256 placeholder; the dest digest will be the empty-bytes sha256.
        setSourceChecksum(
            {
                checksumAlgorithm: 'sha256',
                checksumValue: '47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=',
                checksumType: 'COMPOSITE',
            },
            err => {
                assert.ifError(err);
                Promise.resolve(algorithms.sha256.digest(Buffer.alloc(0))).then(expectedDigest => {
                    const req = _createObjectCopyRequest(destBucketName);
                    objectCopy(
                        authInfo,
                        req,
                        sourceBucketName,
                        objectKey,
                        undefined,
                        log,
                        assertRecomputed('sha256', 'ChecksumSHA256', expectedDigest, done),
                    );
                }, done);
            },
        );
    });

    it('should propagate FULL_OBJECT checksum on 0-byte source (no algo header)', done => {
        // The 0-byte recompute path must not override propagation set by _prepMetadata.
        setSourceChecksum(
            {
                checksumAlgorithm: 'crc32',
                checksumValue: 'AAAAAA==',
                checksumType: 'FULL_OBJECT',
            },
            err => {
                assert.ifError(err);
                const req = _createObjectCopyRequest(destBucketName);
                objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, (err, xml) => {
                    assert.ifError(err);
                    assertXmlContains(xml, '<ChecksumCRC32>AAAAAA==</ChecksumCRC32>');
                    assertXmlContains(xml, '<ChecksumType>FULL_OBJECT</ChecksumType>');
                    metadata.getObjectMD(destBucketName, objectKey, {}, log, (err, md) => {
                        assert.ifError(err);
                        assert.strictEqual(md.checksum.checksumAlgorithm, 'crc32');
                        assert.strictEqual(md.checksum.checksumValue, 'AAAAAA==');
                        assert.strictEqual(md.checksum.checksumType, 'FULL_OBJECT');
                        done();
                    });
                });
            },
        );
    });

    it('should compute empty-bytes CRC64NVME on 0-byte source with no source checksum and no algo header', done => {
        setSourceChecksum(null, err => {
            if (err) {
                return done(err);
            }
            return Promise.resolve(algorithms.crc64nvme.digest(Buffer.alloc(0))).then(expectedDigest => {
                const req = _createObjectCopyRequest(destBucketName);
                objectCopy(
                    authInfo,
                    req,
                    sourceBucketName,
                    objectKey,
                    undefined,
                    log,
                    assertRecomputed('crc64nvme', 'ChecksumCRC64NVME', expectedDigest, done),
                );
            }, done);
        });
    });
});

describe('objectCopy data orphan cleanup on cross-backend copy-to-self', () => {
    const prevConfigBackendsData = data.config.backends.data;
    const prevConfigLocationConstraint1 = data.config.locationConstraints['us-east-1'].type;
    const prevConfigLocationConstraint2 = data.config.locationConstraints['us-east-2'].type;

    before(() => {
        data.config.backends.data = 'multiple';
        data.config.locationConstraints['us-east-1'].type = 'aws_s3';
        data.config.locationConstraints['us-east-2'].type = 'aws_s3';
    });

    after(() => {
        data.config.backends.data = prevConfigBackendsData;
        data.config.locationConstraints['us-east-1'].type = prevConfigLocationConstraint1;
        data.config.locationConstraints['us-east-2'].type = prevConfigLocationConstraint2;
    });

    beforeEach(done => {
        cleanup();
        async.series(
            [
                next => bucketPut(authInfo, putSourceBucketRequest, log, next),
                next =>
                    objectPut(
                        authInfo,
                        versioningTestUtils.createPutObjectRequest(sourceBucketName, objectKey, objData[0]),
                        undefined,
                        log,
                        next,
                    ),
            ],
            done,
        );
    });

    afterEach(() => {
        sinon.restore();
        cleanup();
    });

    it('should reclaim the old location on copy-to-self that lands at a different backend key', done => {
        // Copy-to-self where the new metadata points to a different data key
        // than the source did (cross-backend rewrite via x-amz-meta-scal-
        // location-constraint). The old key is no longer referenced and must
        // be batchDeleted — guards against a pre-existing orphan bug.
        const batchDeleteSpy = sinon.spy(data, 'batchDelete');
        sinon
            .stub(data, 'copyObject')
            .callsFake((req, srcLoc, sMP, dataLocator, ctx, backendInfo, srcBM, dstBM, sse, l, cb) =>
                cb(null, [{ key: 'new-backend-key', dataStoreName: 'us-east-2', size: objData[0].length, start: 0 }]),
            );
        metadata.getObjectMD(sourceBucketName, objectKey, {}, log, (err, srcMd) => {
            assert.ifError(err);
            const oldKeys = srcMd.location.map(l => l.key);
            const req = new DummyRequest({
                bucketName: sourceBucketName,
                namespace,
                objectKey,
                headers: {
                    'x-amz-metadata-directive': 'REPLACE',
                    'x-amz-meta-scal-location-constraint': 'us-east-2',
                },
                url: `/${sourceBucketName}/${objectKey}`,
                socket: {},
            });
            objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, err => {
                assert.ifError(err);
                assert(batchDeleteSpy.calledOnce, 'data.batchDelete should reclaim the old data location');
                const reclaimed = batchDeleteSpy.firstCall.args[0];
                const reclaimedKeys = reclaimed.map(l => l.key);
                assert.deepStrictEqual(
                    reclaimedKeys,
                    oldKeys,
                    'batchDelete should target the old source key, not the new backend key',
                );
                done();
            });
        });
    });

    it('should reclaim the old location when the new backend key collides with the old one', done => {
        // bucketMatch-style external backends derive the backend key from the
        // S3 object key, so a copy-to-self that changes dataStoreName lands at
        // the same `key` in a different backend. Identity must include
        // dataStoreName or the old slot is silently leaked.
        const batchDeleteSpy = sinon.spy(data, 'batchDelete');
        metadata.getObjectMD(sourceBucketName, objectKey, {}, log, (err, srcMd) => {
            assert.ifError(err);
            const oldLoc = srcMd.location[0];
            sinon
                .stub(data, 'copyObject')
                .callsFake((req, srcLoc, sMP, dataLocator, ctx, backendInfo, srcBM, dstBM, sse, l, cb) =>
                    cb(null, [{ key: oldLoc.key, dataStoreName: 'us-east-2', size: objData[0].length, start: 0 }]),
                );
            const req = new DummyRequest({
                bucketName: sourceBucketName,
                namespace,
                objectKey,
                headers: {
                    'x-amz-metadata-directive': 'REPLACE',
                    'x-amz-meta-scal-location-constraint': 'us-east-2',
                },
                url: `/${sourceBucketName}/${objectKey}`,
                socket: {},
            });
            objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, err => {
                assert.ifError(err);
                assert(
                    batchDeleteSpy.calledOnce,
                    'data.batchDelete should reclaim the old slot even when the backend key matches',
                );
                const reclaimed = batchDeleteSpy.firstCall.args[0];
                assert.strictEqual(reclaimed.length, 1);
                assert.strictEqual(
                    reclaimed[0].dataStoreName,
                    oldLoc.dataStoreName,
                    'batchDelete must target the old dataStoreName, not the new one',
                );
                assert.strictEqual(reclaimed[0].key, oldLoc.key);
                done();
            });
        });
    });
});

describe('objectCopy legacy string-location copy-to-self', () => {
    beforeEach(done => {
        cleanup();
        async.series(
            [
                next => bucketPut(authInfo, putSourceBucketRequest, log, next),
                next =>
                    objectPut(
                        authInfo,
                        versioningTestUtils.createPutObjectRequest(sourceBucketName, objectKey, objData[0]),
                        undefined,
                        log,
                        next,
                    ),
            ],
            done,
        );
    });

    afterEach(() => {
        sinon.restore();
        cleanup();
    });

    it('should not delete the reused location on copy-to-self with a legacy string location', done => {
        // Pre-md-model-version-2 objects store `location` as a bare string;
        // versioningPreprocessing then surfaces dataToDelete as a string array
        // while the reused new locator is { key }. The orphan filter must
        // normalize both or it deletes the live data on copy-to-self.
        const batchDeleteSpy = sinon.spy(data, 'batchDelete');
        metadata.getObjectMD(sourceBucketName, objectKey, {}, log, (err, md) => {
            assert.ifError(err);
            const legacyKey = String(md.location[0].key);
            // eslint-disable-next-line no-param-reassign
            md.location = legacyKey;
            // FULL_OBJECT checksum + no algo header keeps us on the propagate
            // (metadata-only reuse) path, so no data.get on the string key.
            // eslint-disable-next-line no-param-reassign
            md.checksum = { checksumAlgorithm: 'crc32', checksumValue: 'AAAAAA==', checksumType: 'FULL_OBJECT' };
            metadata.putObjectMD(sourceBucketName, objectKey, md, {}, log, err => {
                assert.ifError(err);
                const req = new DummyRequest({
                    bucketName: sourceBucketName,
                    namespace,
                    objectKey,
                    headers: { 'x-amz-metadata-directive': 'REPLACE' },
                    url: `/${sourceBucketName}/${objectKey}`,
                    socket: {},
                });
                objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, err => {
                    assert.ifError(err);
                    assert(
                        batchDeleteSpy.notCalled,
                        'the reused legacy string location must not be treated as an orphan',
                    );
                    done();
                });
            });
        });
    });
});

describe('_orphanedDataLocations', () => {
    const orphanedDataLocations = objectCopy._orphanedDataLocations;

    it('should return null when there is nothing to delete', () => {
        const newLocs = [{ dataStoreName: 'l1', key: 'a' }];
        assert.strictEqual(orphanedDataLocations(undefined, newLocs), null);
        assert.strictEqual(orphanedDataLocations(null, newLocs), null);
        assert.strictEqual(orphanedDataLocations([], newLocs), null);
    });

    it('should return null when every prior location is still referenced', () => {
        const locs = [
            { dataStoreName: 'l1', key: 'a' },
            { dataStoreName: 'l1', key: 'b' },
        ];
        assert.strictEqual(orphanedDataLocations(locs, locs), null);
    });

    it('should flag a prior location whose key is no longer referenced', () => {
        const oldLocs = [{ dataStoreName: 'l1', key: 'a' }];
        const newLocs = [{ dataStoreName: 'l1', key: 'b' }];
        assert.deepStrictEqual(orphanedDataLocations(oldLocs, newLocs), oldLocs);
    });

    it('should treat the same key under a different dataStoreName as an orphan', () => {
        const oldLocs = [{ dataStoreName: 'us-east-1', key: 'a' }];
        const newLocs = [{ dataStoreName: 'us-east-2', key: 'a' }];
        assert.deepStrictEqual(orphanedDataLocations(oldLocs, newLocs), oldLocs);
    });

    it('should return only the subset of prior locations that are orphaned', () => {
        const reused = { dataStoreName: 'l1', key: 'keep' };
        const orphan = { dataStoreName: 'l1', key: 'gone' };
        assert.deepStrictEqual(orphanedDataLocations([reused, orphan], [reused]), [orphan]);
    });

    it('should not flag a key referenced by any of several new locations', () => {
        const oldLocs = [{ dataStoreName: 'l1', key: 'a' }];
        const newLocs = [
            { dataStoreName: 'l1', key: 'x' },
            { dataStoreName: 'l1', key: 'a' },
        ];
        assert.strictEqual(orphanedDataLocations(oldLocs, newLocs), null);
    });

    it('should normalize a reused legacy string location (not an orphan)', () => {
        // pre-md-model-version-2 string location reused as { key } by goGetData
        assert.strictEqual(orphanedDataLocations(['legacyKey'], [{ key: 'legacyKey' }]), null);
    });

    it('should flag a legacy string location that is no longer referenced', () => {
        assert.deepStrictEqual(orphanedDataLocations(['oldKey'], [{ key: 'newKey' }]), ['oldKey']);
    });
});

describe('objectCopy source size limit', () => {
    const testPutObjectRequest = versioningTestUtils.createPutObjectRequest(sourceBucketName, objectKey, objData[0]);
    const sourceSize = objData[0].length;
    let originalMaximumUploadSize;

    before(done => {
        cleanup();
        originalMaximumUploadSize = constants.maximumAllowedUploadSize;
        async.series(
            [
                callback => bucketPut(authInfo, putDestBucketRequest, log, callback),
                callback => bucketPut(authInfo, putSourceBucketRequest, log, callback),
                callback => objectPut(authInfo, testPutObjectRequest, undefined, log, callback),
            ],
            done,
        );
    });

    after(() => {
        constants.maximumAllowedUploadSize = originalMaximumUploadSize;
        config.bypassMaxPutObjectSize = false;
        cleanup();
    });

    it('should allow CopyObject when source size equals the limit', done => {
        constants.maximumAllowedUploadSize = sourceSize;
        const testObjectCopyRequest = _createObjectCopyRequest(destBucketName);
        objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, err => {
            assert.ifError(err);
            done();
        });
    });

    it('should reject CopyObject when source size exceeds the limit', done => {
        constants.maximumAllowedUploadSize = sourceSize - 1;
        const testObjectCopyRequest = _createObjectCopyRequest(destBucketName);
        objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, err => {
            assert(err);
            assert.strictEqual(err.is.InvalidRequest, true);
            assert.match(
                err.description,
                /The specified copy source is larger than the maximum allowable size for a copy source/,
            );
            done();
        });
    });

    it('should allow CopyObject when source size exceeds the limit but bypass flag is set', done => {
        constants.maximumAllowedUploadSize = sourceSize - 1;
        config.bypassMaxPutObjectSize = true;
        const testObjectCopyRequest = _createObjectCopyRequest(destBucketName);
        objectCopy(authInfo, testObjectCopyRequest, sourceBucketName, objectKey, undefined, log, err => {
            assert.ifError(err);
            done();
        });
    });
});

describe('objectCopy with checksums disabled', () => {
    const sourceChecksum = {
        checksumAlgorithm: 'crc32',
        checksumValue: 'AAAAAA==',
        checksumType: 'FULL_OBJECT',
    };
    let originalIntegrityChecks;

    beforeEach(done => {
        originalIntegrityChecks = config.integrityChecks;
        cleanup();
        async.series(
            [
                next => bucketPut(authInfo, putDestBucketRequest, log, next),
                next => bucketPut(authInfo, putSourceBucketRequest, log, next),
                next =>
                    objectPut(
                        authInfo,
                        versioningTestUtils.createPutObjectRequest(sourceBucketName, objectKey, objData[0]),
                        undefined,
                        log,
                        next,
                    ),
            ],
            done,
        );
    });

    afterEach(() => {
        config.integrityChecks = originalIntegrityChecks;
        sinon.restore();
        cleanup();
    });

    // Runs a copy with checksums disabled and hands the destination metadata back.
    function copyDisabled(headers, cb) {
        config.integrityChecks = { enabled: false };
        const req = _createObjectCopyRequest(destBucketName, headers);
        return objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, (err, xml) => {
            assert.ifError(err);
            return metadata.getObjectMD(destBucketName, objectKey, {}, log, (mdErr, md) => {
                assert.ifError(mdErr);
                cb(xml, md);
            });
        });
    }

    it('should not store a checksum when the source has none', done => {
        setSourceChecksum(null, err => {
            assert.ifError(err);
            copyDisabled(undefined, (xml, md) => {
                assert.strictEqual(md.checksum, undefined);
                assert.doesNotMatch(xml, /<Checksum/, 'response should carry no checksum');
                done();
            });
        });
    });

    it('should not inherit the source checksum', done => {
        setSourceChecksum(sourceChecksum, err => {
            assert.ifError(err);
            copyDisabled(undefined, (xml, md) => {
                assert.strictEqual(md.checksum, undefined, 'destination must not inherit the source checksum');
                done();
            });
        });
    });

    it('should ignore x-amz-checksum-algorithm instead of recomputing', done => {
        setSourceChecksum(sourceChecksum, err => {
            assert.ifError(err);
            // sha256 differs from the source's crc32, which would normally force a
            // recompute — the expensive path this flag exists to avoid.
            copyDisabled({ 'x-amz-checksum-algorithm': 'SHA256' }, (xml, md) => {
                assert.strictEqual(md.checksum, undefined);
                done();
            });
        });
    });

    it('should not reject an invalid x-amz-checksum-algorithm', done => {
        setSourceChecksum(null, err => {
            assert.ifError(err);
            copyDisabled({ 'x-amz-checksum-algorithm': 'NOT-AN-ALGO' }, (xml, md) => {
                assert.strictEqual(md.checksum, undefined);
                done();
            });
        });
    });

    it('should still reject an invalid x-amz-checksum-algorithm when enabled', done => {
        config.integrityChecks = { enabled: true };
        const req = _createObjectCopyRequest(destBucketName, { 'x-amz-checksum-algorithm': 'NOT-AN-ALGO' });
        objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, err => {
            assert(err, 'should reject');
            assert.strictEqual(err.message, 'InvalidRequest');
            done();
        });
    });

    it('should recompute again once re-enabled', done => {
        config.integrityChecks = { enabled: true };
        setSourceChecksum(null, err => {
            assert.ifError(err);
            const req = _createObjectCopyRequest(destBucketName);
            objectCopy(authInfo, req, sourceBucketName, objectKey, undefined, log, (err, xml) => {
                assert.ifError(err);
                assert.match(xml, /<ChecksumCRC64NVME>/, 'enabled should recompute the default checksum');
                done();
            });
        });
    });
});

describe('objectCopy self-copy with SSE', () => {
    const plaintext = Buffer.from('this-must-become-encrypted', 'utf8');

    function putObject(headers, cb, body = plaintext) {
        const request = new DummyRequest(
            {
                bucketName: destBucketName,
                namespace,
                objectKey,
                headers,
                url: `/${destBucketName}/${objectKey}`,
            },
            body,
        );
        return objectPut(authInfo, request, undefined, log, err => cb(err));
    }

    function selfCopy(headers, cb) {
        const request = _createObjectCopyRequest(destBucketName, headers);
        return objectCopy(authInfo, request, destBucketName, objectKey, undefined, log, err => cb(err));
    }

    function getLocations(cb) {
        return metadata.getObjectMD(destBucketName, objectKey, {}, log, (err, md) => cb(err, md && md.location));
    }

    function getBody(cb) {
        const request = new DummyRequest({
            bucketName: destBucketName,
            namespace,
            objectKey,
            headers: {},
            url: `/${destBucketName}/${objectKey}`,
        });
        return objectGet(authInfo, request, false, log, (err, dataLocator) => {
            if (err) {
                return cb(err);
            }
            return async.mapSeries(
                dataLocator,
                (location, next) =>
                    data.get(location, null, log, (err, stream) => {
                        if (err) {
                            return next(err);
                        }
                        const chunks = [];
                        stream.on('data', chunk => chunks.push(chunk));
                        stream.on('error', next);
                        return stream.on('end', () => next(null, Buffer.concat(chunks)));
                    }),
                (err, parts) => cb(err, parts && Buffer.concat(parts)),
            );
        });
    }

    function createKey(cb) {
        return kms.client.createBucketKey(destBucketName, log, (err, keyId, keyArn) => cb(err, keyArn));
    }

    function kmsHeaders(keyArn) {
        return {
            'x-amz-server-side-encryption': 'aws:kms',
            'x-amz-server-side-encryption-aws-kms-key-id': keyArn,
        };
    }

    const replaceMetadataHeaders = {
        'x-amz-metadata-directive': 'REPLACE',
        'x-amz-meta-updated': 'true',
    };

    // Asserts the object data was rewritten: new locations, encrypted except
    // when the copy writes the data unencrypted (`encrypted` is false), the old
    // locations gone from the data store, and the original bytes read back.
    function assertDataRewritten(locationsBefore, done, { expectedBody = plaintext, encrypted = true } = {}) {
        return getLocations((err, locationsAfter) => {
            assert.ifError(err);
            assert.notDeepStrictEqual(
                locationsAfter.map(loc => loc.key),
                locationsBefore.map(loc => loc.key),
            );
            locationsAfter.forEach(loc => {
                if (encrypted) {
                    assert(loc.cipheredDataKey, 'new data location must be encrypted');
                    assert.notDeepStrictEqual(ds[loc.key].value, expectedBody);
                } else {
                    assert.strictEqual(loc.cipheredDataKey, undefined);
                }
            });
            locationsBefore.forEach(loc => assert.strictEqual(ds[loc.key], undefined));
            return getBody((err, body) => {
                assert.ifError(err);
                // Compare digests: a failed comparison of multi-MiB buffers
                // builds a diff that exhausts the memory.
                assert.strictEqual(md5(body), md5(expectedBody), 'the content read back must be the original');
                done();
            });
        });
    }

    function assertDataKept(locationsBefore, done) {
        const dataOf = locations =>
            locations.map(({ key, dataStoreName, cipheredDataKey }) => ({ key, dataStoreName, cipheredDataKey }));
        return getLocations((err, locationsAfter) => {
            assert.ifError(err);
            assert.deepStrictEqual(dataOf(locationsAfter), dataOf(locationsBefore));
            return getBody((err, body) => {
                assert.ifError(err);
                assert.deepStrictEqual(body, plaintext);
                done();
            });
        });
    }

    function updateObjectMD(update, cb) {
        return metadata.getObjectMD(destBucketName, objectKey, {}, log, (err, md) => {
            if (err) {
                return cb(err);
            }
            update(md);
            return metadata.putObjectMD(destBucketName, objectKey, md, {}, log, err => cb(err, md.location));
        });
    }

    // The in-memory metadata returns the stored object itself: copy it to
    // compare before and after.
    function getObjectMD(cb) {
        return metadata.getObjectMD(destBucketName, objectKey, {}, log, (err, md) =>
            cb(err, md && JSON.parse(JSON.stringify(md))),
        );
    }

    function recordKeyOnLocations(md, keyArn) {
        md.location.forEach(location => {
            /* eslint-disable no-param-reassign */
            location.masterKeyId = keyArn;
            location.algorithm = 'aws:kms';
            /* eslint-enable no-param-reassign */
        });
    }

    // Puts the object encrypted under dataMasterKey, then sets
    // metadataMasterKey as the master key in the object metadata and records
    // recordedMasterKey on every location, as a metadata-only self-copy does.
    // A plain put records no key on the locations. With metadataMasterKey
    // other than dataMasterKey, the metadata does not name the key of the
    // data. Self-copies made before CLDSRV-910 left objects in this state:
    // they changed the master key without rewriting the data. The code no
    // longer produces it.
    function putObjectWithKeys({ dataMasterKey, metadataMasterKey, recordedMasterKey, body }, cb) {
        return putObject(
            kmsHeaders(dataMasterKey),
            err => {
                if (err) {
                    return cb(err);
                }
                return updateObjectMD(md => {
                    // eslint-disable-next-line no-param-reassign
                    md['x-amz-server-side-encryption-aws-kms-key-id'] = metadataMasterKey;
                    recordKeyOnLocations(md, recordedMasterKey);
                }, cb);
            },
            body,
        );
    }

    function removeEncryptionFromMetadata(md) {
        /* eslint-disable no-param-reassign */
        md['x-amz-server-side-encryption'] = '';
        md['x-amz-server-side-encryption-aws-kms-key-id'] = '';
        /* eslint-enable no-param-reassign */
    }

    // Puts the object encrypted under masterKey, then removes the encryption
    // from the object metadata and records masterKey on every location. Before
    // CLDSRV-1072, a self-copy without SSE headers in a bucket without default
    // encryption left objects in this state: it changed only the metadata. The
    // code no longer produces it.
    function putObjectEncryptedOnlyInLocations(masterKey, cb) {
        return putObject(kmsHeaders(masterKey), err => {
            if (err) {
                return cb(err);
            }
            return updateObjectMD(md => {
                removeEncryptionFromMetadata(md);
                recordKeyOnLocations(md, masterKey);
            }, cb);
        });
    }

    function createKeys(count, cb) {
        return async.timesSeries(count, (n, next) => createKey(next), cb);
    }

    function initiateMpu(key, headers, cb) {
        const request = new DummyRequest({
            bucketName: destBucketName,
            namespace,
            objectKey: key,
            headers: { host: `${destBucketName}.s3.amazonaws.com`, ...headers },
            url: `/${key}?uploads`,
        });
        return initiateMultipartUpload(authInfo, request, log, (err, xml) => {
            if (err) {
                return cb(err);
            }
            return parseString(xml, (err, json) => cb(err, json && json.InitiateMultipartUploadResult.UploadId[0]));
        });
    }

    function partRequest(key, uploadId, partNumber, body, headers = {}) {
        return new DummyRequest(
            {
                bucketName: destBucketName,
                namespace,
                objectKey: key,
                headers: { host: `${destBucketName}.s3.amazonaws.com`, ...headers },
                url: `/${key}?partNumber=${partNumber}&uploadId=${uploadId}`,
                query: { partNumber, uploadId },
            },
            body,
        );
    }

    function completeMpu(key, uploadId, partETags, cb) {
        const parts = partETags
            .map((eTag, i) => `<Part><PartNumber>${i + 1}</PartNumber><ETag>"${eTag}"</ETag></Part>`)
            .join('');
        const request = {
            bucketName: destBucketName,
            namespace,
            objectKey: key,
            parsedHost: 's3.amazonaws.com',
            url: `/${key}?uploadId=${uploadId}`,
            headers: { host: `${destBucketName}.s3.amazonaws.com` },
            query: { uploadId },
            post: `<CompleteMultipartUpload>${parts}</CompleteMultipartUpload>`,
        };
        return completeMultipartUpload(authInfo, request, log, err => cb(err));
    }

    const md5 = body => crypto.createHash('md5').update(body).digest('hex');

    beforeEach(done => {
        cleanup();
        bucketPut(authInfo, putDestBucketRequest, log, done);
    });

    afterEach(() => {
        sinon.restore();
        cleanup();
    });

    it('should encrypt the data of an unencrypted object', done => {
        async.waterfall(
            [
                next => putObject({}, next),
                next => getLocations(next),
                (locationsBefore, next) =>
                    selfCopy({ 'x-amz-server-side-encryption': 'AES256' }, err => next(err, locationsBefore)),
            ],
            (err, locationsBefore) => {
                assert.ifError(err);
                assertDataRewritten(locationsBefore, done);
            },
        );
    });

    it('should re-encrypt the data when the copy names a different key', done => {
        async.waterfall(
            [
                next => createKey(next),
                (sourceKey, next) => putObject(kmsHeaders(sourceKey), next),
                next => getLocations(next),
                (locationsBefore, next) =>
                    createKey((err, destKey) => {
                        if (err) {
                            return next(err);
                        }
                        return selfCopy(kmsHeaders(destKey), err => next(err, locationsBefore));
                    }),
            ],
            (err, locationsBefore) => {
                assert.ifError(err);
                assertDataRewritten(locationsBefore, done);
            },
        );
    });

    it('should keep the data when the copy names the same key', done => {
        const cipherBundleSpy = sinon.spy(kms, 'createCipherBundle');
        let sourceKey;
        async.waterfall(
            [
                next => createKey(next),
                (key, next) => {
                    sourceKey = key;
                    return putObject(kmsHeaders(sourceKey), next);
                },
                next => getLocations(next),
                (locationsBefore, next) => {
                    cipherBundleSpy.resetHistory();
                    return selfCopy({ ...kmsHeaders(sourceKey), ...replaceMetadataHeaders }, err =>
                        next(err, locationsBefore),
                    );
                },
            ],
            (err, locationsBefore) => {
                assert.ifError(err);
                sinon.assert.notCalled(cipherBundleSpy);
                assertDataKept(locationsBefore, done);
            },
        );
    });

    it('should keep the data when the copy names the same key without its ARN prefix', done => {
        let sourceKey;
        async.waterfall(
            [
                next => createKey(next),
                (key, next) => {
                    sourceKey = key;
                    return putObject(kmsHeaders(sourceKey), next);
                },
                next => getLocations(next),
                (locationsBefore, next) =>
                    selfCopy({ ...kmsHeaders(sourceKey.slice(kms.arnPrefix.length)), ...replaceMetadataHeaders }, err =>
                        next(err, locationsBefore),
                    ),
            ],
            (err, locationsBefore) => {
                assert.ifError(err);
                assertDataKept(locationsBefore, done);
            },
        );
    });

    it('should keep the data when the bucket encryption applies the same key', done => {
        const putEncryptedBucketRequest = _createBucketPutRequest(destBucketName);
        putEncryptedBucketRequest.headers['x-amz-scal-server-side-encryption'] = 'AES256';
        cleanup();
        async.waterfall(
            [
                next => bucketPut(authInfo, putEncryptedBucketRequest, log, err => next(err)),
                next => putObject({}, next),
                next => getLocations(next),
                (locationsBefore, next) => selfCopy(replaceMetadataHeaders, err => next(err, locationsBefore)),
            ],
            (err, locationsBefore) => {
                assert.ifError(err);
                assertDataKept(locationsBefore, done);
            },
        );
    });

    it('should encrypt the data when only the metadata says it is encrypted', done => {
        async.waterfall(
            [
                next => createKey(next),
                (keyArn, next) => putObject({}, err => next(err, keyArn)),
                (keyArn, next) =>
                    metadata.getObjectMD(destBucketName, objectKey, {}, log, (err, md) => {
                        if (err) {
                            return next(err);
                        }
                        /* eslint-disable no-param-reassign */
                        md['x-amz-server-side-encryption'] = 'aws:kms';
                        md['x-amz-server-side-encryption-aws-kms-key-id'] = keyArn;
                        /* eslint-enable no-param-reassign */
                        return metadata.putObjectMD(destBucketName, objectKey, md, {}, log, err =>
                            next(err, keyArn, md.location),
                        );
                    }),
                (keyArn, locationsBefore, next) =>
                    selfCopy({ ...kmsHeaders(keyArn), ...replaceMetadataHeaders }, err => next(err, locationsBefore)),
            ],
            (err, locationsBefore) => {
                assert.ifError(err);
                assertDataRewritten(locationsBefore, done);
            },
        );
    });

    it('should keep the object unchanged when the KMS fails during the rewrite', done => {
        const kmsError = new Error('KMS unavailable');
        async.waterfall(
            [
                next => putObject({}, next),
                next => getLocations(next),
                (locationsBefore, next) => {
                    sinon.stub(kms, 'createCipherBundle').callsFake((sse, log, cb) => cb(kmsError));
                    return selfCopy({ 'x-amz-server-side-encryption': 'AES256' }, err => {
                        assert.strictEqual(err, kmsError);
                        sinon.restore();
                        next(null, locationsBefore);
                    });
                },
            ],
            (err, locationsBefore) => {
                assert.ifError(err);
                locationsBefore.forEach(loc => assert.deepStrictEqual(ds[loc.key].value, plaintext));
                assertDataKept(locationsBefore, done);
            },
        );
    });

    it('should re-encrypt the data when the copy names a different key and a checksum algorithm', done => {
        async.waterfall(
            [
                next => createKey(next),
                (sourceKey, next) => putObject(kmsHeaders(sourceKey), next),
                next => getLocations(next),
                (locationsBefore, next) =>
                    createKey((err, destKey) => {
                        if (err) {
                            return next(err);
                        }
                        return selfCopy({ ...kmsHeaders(destKey), 'x-amz-checksum-algorithm': 'SHA256' }, err =>
                            next(err, locationsBefore),
                        );
                    }),
            ],
            (err, locationsBefore) => {
                assert.ifError(err);
                assertDataRewritten(locationsBefore, done);
            },
        );
    });

    it('should keep the data when the copy names the same key and a checksum algorithm', done => {
        let sourceKey;
        async.waterfall(
            [
                next => createKey(next),
                (key, next) => {
                    sourceKey = key;
                    return putObject(kmsHeaders(sourceKey), next);
                },
                next => getLocations(next),
                (locationsBefore, next) =>
                    selfCopy(
                        { ...kmsHeaders(sourceKey), ...replaceMetadataHeaders, 'x-amz-checksum-algorithm': 'SHA256' },
                        err => next(err, locationsBefore),
                    ),
            ],
            (err, locationsBefore) => {
                assert.ifError(err);
                assertDataKept(locationsBefore, done);
            },
        );
    });

    it('should keep the data when the copy is not encrypted', done => {
        async.waterfall(
            [
                next => putObject({}, next),
                next => getLocations(next),
                (locationsBefore, next) => selfCopy(replaceMetadataHeaders, err => next(err, locationsBefore)),
            ],
            (err, locationsBefore) => {
                assert.ifError(err);
                assertDataKept(locationsBefore, done);
            },
        );
    });

    // Asserts the object metadata says the object is not encrypted.
    function assertMetadataUnencrypted(cb) {
        return getObjectMD((err, md) => {
            assert.ifError(err);
            assert.strictEqual(md['x-amz-server-side-encryption'], '');
            assert.strictEqual(md['x-amz-server-side-encryption-aws-kms-key-id'], '');
            cb();
        });
    }

    it('should decrypt the data when the copy is not encrypted', done => {
        async.waterfall(
            [
                next => createKey(next),
                (keyArn, next) => putObject(kmsHeaders(keyArn), next),
                next => getLocations(next),
                (locationsBefore, next) => selfCopy(replaceMetadataHeaders, err => next(err, locationsBefore)),
            ],
            (err, locationsBefore) => {
                assert.ifError(err);
                assertMetadataUnencrypted(() => assertDataRewritten(locationsBefore, done, { encrypted: false }));
            },
        );
    });

    it('should decrypt the data when the bucket key is not default encryption', done => {
        async.waterfall(
            [
                // Without a key ID, the put creates a bucket key that applies
                // only to requests asking for encryption.
                next => putObject({ 'x-amz-server-side-encryption': 'aws:kms' }, next),
                next => getLocations(next),
                (locationsBefore, next) => selfCopy(replaceMetadataHeaders, err => next(err, locationsBefore)),
            ],
            (err, locationsBefore) => {
                assert.ifError(err);
                assertMetadataUnencrypted(() => assertDataRewritten(locationsBefore, done, { encrypted: false }));
            },
        );
    });

    it('should decrypt the data of an object whose metadata says it is not encrypted', done => {
        async.waterfall(
            [
                next => createKey(next),
                (keyArn, next) => putObjectEncryptedOnlyInLocations(keyArn, next),
                (locationsBefore, next) => selfCopy(replaceMetadataHeaders, err => next(err, locationsBefore)),
            ],
            (err, locationsBefore) => {
                assert.ifError(err);
                assertMetadataUnencrypted(() => assertDataRewritten(locationsBefore, done, { encrypted: false }));
            },
        );
    });

    function assertMetadataEncrypted(keyArn, cb) {
        return getObjectMD((err, md) => {
            assert.ifError(err);
            assert.strictEqual(md['x-amz-server-side-encryption'], 'aws:kms');
            assert.strictEqual(md['x-amz-server-side-encryption-aws-kms-key-id'], keyArn);
            cb();
        });
    }

    // Self-copies an encrypted object without SSE headers, and asserts the
    // copy kept the data and its encryption.
    function selfCopyKeepsDataAndEncryption(done) {
        return async.waterfall(
            [
                next => createKey(next),
                (keyArn, next) => putObject(kmsHeaders(keyArn), err => next(err, keyArn)),
                (keyArn, next) => getLocations((err, locationsBefore) => next(err, keyArn, locationsBefore)),
                (keyArn, locationsBefore, next) =>
                    selfCopy(replaceMetadataHeaders, err => next(err, keyArn, locationsBefore)),
            ],
            (err, keyArn, locationsBefore) => {
                assert.ifError(err);
                assertMetadataEncrypted(keyArn, () => assertDataKept(locationsBefore, done));
            },
        );
    }

    describe('on an AWS location without versioning', () => {
        beforeEach(() => {
            sinon.replace(data.config.backends, 'data', 'multiple');
            sinon.replace(data.config.locationConstraints['us-east-1'], 'type', 'aws_s3');
            sinon.replace(data.config.locationConstraints['us-east-1'].details, 'supportsVersioning', false);
        });

        afterEach(() => sinon.restore());

        it('should keep the data and its encryption when the copy is not encrypted', done =>
            selfCopyKeepsDataAndEncryption(done));
    });

    describe('on a location without versioning', () => {
        beforeEach(() => {
            sinon.replace(data.config.backends, 'data', 'multiple');
            sinon.replace(data.config.locationConstraints['us-east-1'], 'type', 'azure');
        });

        afterEach(() => sinon.restore());

        it('should keep the data and its encryption when the copy is not encrypted', done =>
            selfCopyKeepsDataAndEncryption(done));

        it(
            'should keep the data and restore its encryption in the metadata of an object ' +
                'whose metadata says it is not encrypted',
            done => {
                async.waterfall(
                    [
                        next => createKey(next),
                        (keyArn, next) =>
                            putObjectEncryptedOnlyInLocations(keyArn, (err, locationsBefore) =>
                                next(err, keyArn, locationsBefore),
                            ),
                        (keyArn, locationsBefore, next) =>
                            selfCopy(replaceMetadataHeaders, err => next(err, keyArn, locationsBefore)),
                    ],
                    (err, keyArn, locationsBefore) => {
                        assert.ifError(err);
                        assertMetadataEncrypted(keyArn, () => assertDataKept(locationsBefore, done));
                    },
                );
            },
        );

        it(
            'should keep the data and name the key it is encrypted under in the metadata of an object ' +
                'whose metadata names another key, when the copy recomputes the checksum',
            done => {
                async.waterfall(
                    [
                        next => createKeys(2, next),
                        // The data is encrypted under dataMasterKey, which its
                        // locations record, but the metadata names
                        // metadataMasterKey.
                        // Self-copies made before CLDSRV-910 left objects in this state.
                        ([dataMasterKey, metadataMasterKey], next) =>
                            putObjectWithKeys(
                                { dataMasterKey, metadataMasterKey, recordedMasterKey: dataMasterKey },
                                (err, locationsBefore) => next(err, dataMasterKey, locationsBefore),
                            ),
                        // Recomputing the checksum makes the copy check which key
                        // decrypts the data.
                        (dataMasterKey, locationsBefore, next) =>
                            selfCopy({ ...replaceMetadataHeaders, 'x-amz-checksum-algorithm': 'SHA256' }, err =>
                                next(err, dataMasterKey, locationsBefore),
                            ),
                    ],
                    (err, dataMasterKey, locationsBefore) => {
                        assert.ifError(err);
                        assertMetadataEncrypted(dataMasterKey, () => assertDataKept(locationsBefore, done));
                    },
                );
            },
        );
    });

    describe('which master key decrypts the data', () => {
        // The test first sets up an object that a self-copy must refuse. Runs
        // the self-copy, and asserts it failed and changed neither the metadata
        // nor the data store.
        function selfCopyLeavesObjectUnchanged(headers, cb) {
            return getObjectMD((err, mdBefore) => {
                if (err) {
                    return cb(err);
                }
                const dataStoreSize = ds.length;
                return selfCopy(headers, copyErr => {
                    assert(copyErr, 'the copy must fail');
                    assert.strictEqual(ds.length, dataStoreSize);
                    mdBefore.location.forEach(loc => assert(ds[loc.key], 'original data must stay in the data store'));
                    return getObjectMD((err, mdAfter) => {
                        assert.ifError(err);
                        assert.deepStrictEqual(mdAfter, mdBefore);
                        cb(null, copyErr);
                    });
                });
            });
        }

        it('should copy only the metadata when the copy asks for the key the data is encrypted under', done => {
            async.waterfall(
                [
                    next => createKeys(2, next),
                    // The data is encrypted under dataMasterKey, but the
                    // metadata names metadataMasterKey.
                    // Self-copies made before CLDSRV-910 left objects in this state.
                    ([dataMasterKey, metadataMasterKey], next) =>
                        putObjectWithKeys(
                            { dataMasterKey, metadataMasterKey, recordedMasterKey: dataMasterKey },
                            (err, locationsBefore) => next(err, dataMasterKey, locationsBefore),
                        ),
                    // The copy asks for dataMasterKey, which repairs the object.
                    (dataMasterKey, locationsBefore, next) =>
                        selfCopy(kmsHeaders(dataMasterKey), err => next(err, dataMasterKey, locationsBefore)),
                    (dataMasterKey, locationsBefore, next) =>
                        getObjectMD((err, md) => next(err, dataMasterKey, md, locationsBefore)),
                ],
                (err, dataMasterKey, md, locationsBefore) => {
                    assert.ifError(err);
                    // The metadata names dataMasterKey again, and the data was
                    // not rewritten.
                    assert.strictEqual(md['x-amz-server-side-encryption-aws-kms-key-id'], dataMasterKey);
                    assertDataKept(locationsBefore, done);
                },
            );
        });

        it('should decrypt the data with the key its locations record when re-encrypting it', done => {
            async.waterfall(
                [
                    next => createKeys(3, next),
                    // The data is encrypted under dataMasterKey, which its
                    // locations record, but the metadata names
                    // metadataMasterKey.
                    // Self-copies made before CLDSRV-910 left objects in this state.
                    ([dataMasterKey, metadataMasterKey, destMasterKey], next) =>
                        putObjectWithKeys(
                            { dataMasterKey, metadataMasterKey, recordedMasterKey: dataMasterKey },
                            (err, locationsBefore) => next(err, destMasterKey, locationsBefore),
                        ),
                    // The copy asks for a third key, so the data is rewritten.
                    (destMasterKey, locationsBefore, next) =>
                        selfCopy(kmsHeaders(destMasterKey), err => next(err, locationsBefore)),
                ],
                (err, locationsBefore) => {
                    assert.ifError(err);
                    // The original bytes read back: the copy decrypted the data
                    // with dataMasterKey, not metadataMasterKey.
                    assertDataRewritten(locationsBefore, done);
                },
            );
        });

        it('should keep the data when a copy asks for its master key after a copy removed the encryption', done => {
            async.waterfall(
                [
                    next => createKeys(2, next),
                    // The data is encrypted under dataMasterKey, but the
                    // metadata names metadataMasterKey.
                    // Self-copies made before CLDSRV-910 left objects in this state.
                    ([dataMasterKey, metadataMasterKey], next) =>
                        putObjectWithKeys(
                            { dataMasterKey, metadataMasterKey, recordedMasterKey: metadataMasterKey },
                            err => next(err, dataMasterKey),
                        ),
                    // The encryption is also removed from the metadata, and the
                    // locations still record metadataMasterKey. Before
                    // CLDSRV-1072, a self-copy without SSE headers in a bucket
                    // without default encryption left objects in this state.
                    (dataMasterKey, next) =>
                        updateObjectMD(removeEncryptionFromMetadata, (err, locationsBefore) =>
                            next(err, dataMasterKey, locationsBefore),
                        ),
                    // The copy asks for dataMasterKey: the data is already
                    // under it, so only the metadata changes.
                    (dataMasterKey, locationsBefore, next) =>
                        selfCopy(kmsHeaders(dataMasterKey), err => next(err, locationsBefore)),
                ],
                (err, locationsBefore) => {
                    assert.ifError(err);
                    assertDataKept(locationsBefore, done);
                },
            );
        });

        it('should refuse the copy when no key decrypts the data', done => {
            async.waterfall(
                [
                    next => createKeys(3, next),
                    // The data is encrypted under dataMasterKey, but neither
                    // the metadata nor the locations name it.
                    // Self-copies made before CLDSRV-910 left objects in this state.
                    ([dataMasterKey, metadataMasterKey, destMasterKey], next) =>
                        putObjectWithKeys(
                            { dataMasterKey, metadataMasterKey, recordedMasterKey: metadataMasterKey },
                            err => next(err, destMasterKey),
                        ),
                    // The copy tries metadataMasterKey and destMasterKey, and
                    // neither decrypts the data.
                    (destMasterKey, next) => selfCopyLeavesObjectUnchanged(kmsHeaders(destMasterKey), next),
                ],
                (err, copyErr) => {
                    assert.ifError(err);
                    assert(copyErr.is.InternalError, `expected InternalError, got ${copyErr}`);
                    done();
                },
            );
        });

        it('should refuse an unencrypted copy when no key decrypts the data', done => {
            async.waterfall(
                [
                    next => createKeys(2, next),
                    // The data is encrypted under dataMasterKey, but neither
                    // the metadata nor the locations name it.
                    // Self-copies made before CLDSRV-910 left objects in this state.
                    ([dataMasterKey, metadataMasterKey], next) =>
                        putObjectWithKeys(
                            { dataMasterKey, metadataMasterKey, recordedMasterKey: metadataMasterKey },
                            err => next(err),
                        ),
                    // The copy decrypts the data, but metadataMasterKey does not
                    // decrypt it.
                    next => selfCopyLeavesObjectUnchanged(replaceMetadataHeaders, next),
                ],
                (err, copyErr) => {
                    assert.ifError(err);
                    assert.strictEqual(copyErr.message, 'InternalError');
                    done();
                },
            );
        });

        it('should refuse the copy when the encrypted data has no recorded MD5', done => {
            async.waterfall(
                [
                    next => createKeys(2, next),
                    // The locations record the key, so the copy checks which
                    // key decrypts the data before rewriting it.
                    ([dataMasterKey, destMasterKey], next) =>
                        putObjectWithKeys(
                            { dataMasterKey, metadataMasterKey: dataMasterKey, recordedMasterKey: dataMasterKey },
                            err => next(err, destMasterKey),
                        ),
                    // Without an MD5 to compare with, the check cannot pass.
                    (destMasterKey, next) =>
                        updateObjectMD(
                            // eslint-disable-next-line no-param-reassign
                            md => md.location.forEach(location => delete location.dataStoreETag),
                            err => next(err, destMasterKey),
                        ),
                    (destMasterKey, next) => selfCopyLeavesObjectUnchanged(kmsHeaders(destMasterKey), next),
                ],
                (err, copyErr) => {
                    assert.ifError(err);
                    assert(copyErr.is.InternalError, `expected InternalError, got ${copyErr}`);
                    done();
                },
            );
        });

        it('should return the KMS error of the metadata master key when no other key decrypts the data', done => {
            const kmsError = new Error('KMS unavailable');
            async.waterfall(
                [
                    next => createKeys(2, next),
                    ([dataMasterKey, destMasterKey], next) =>
                        putObjectWithKeys(
                            { dataMasterKey, metadataMasterKey: dataMasterKey, recordedMasterKey: dataMasterKey },
                            err => next(err, dataMasterKey, destMasterKey),
                        ),
                    // The KMS fails for dataMasterKey, the key the metadata
                    // and the locations name, and destMasterKey does not
                    // decrypt the data.
                    (dataMasterKey, destMasterKey, next) => {
                        const createDecipherBundle = kms.createDecipherBundle;
                        sinon
                            .stub(kms, 'createDecipherBundle')
                            .callsFake((sse, offset, log, cb) =>
                                kms.isSameMasterKey(sse.masterKeyId, dataMasterKey, log)
                                    ? cb(kmsError)
                                    : createDecipherBundle.call(kms, sse, offset, log, cb),
                            );
                        return selfCopyLeavesObjectUnchanged(kmsHeaders(destMasterKey), next);
                    },
                ],
                (err, copyErr) => {
                    assert.ifError(err);
                    assert.strictEqual(copyErr, kmsError);
                    done();
                },
            );
        });

        it('should rewrite the data without reading it first when its locations record no key', done => {
            async.waterfall(
                [
                    next => createKeys(2, next),
                    // A plain put records no key on the locations.
                    ([dataMasterKey, destMasterKey], next) =>
                        putObject(kmsHeaders(dataMasterKey), err => next(err, destMasterKey)),
                    (destMasterKey, next) =>
                        getLocations((err, locationsBefore) => next(err, destMasterKey, locationsBefore)),
                    (destMasterKey, locationsBefore, next) => {
                        const dataGetSpy = sinon.spy(data, 'get');
                        return selfCopy(kmsHeaders(destMasterKey), err =>
                            next(err, dataGetSpy.callCount, locationsBefore),
                        );
                    },
                ],
                (err, dataReads, locationsBefore) => {
                    assert.ifError(err);
                    // Only the read of the rewrite: no check before it.
                    assert.strictEqual(dataReads, 1);
                    assertDataRewritten(locationsBefore, done);
                },
            );
        });

        it('should encrypt plaintext data recorded as encrypted', done => {
            async.waterfall(
                [
                    next => createKey(next),
                    (keyArn, next) => putObject({}, err => next(err, keyArn)),
                    // Self-copies made before CLDSRV-910 left objects in this
                    // state: one that asked for encryption marked the
                    // plaintext data as encrypted without rewriting it, and a
                    // later one recorded the key on the locations.
                    (keyArn, next) =>
                        updateObjectMD(
                            md => {
                                /* eslint-disable no-param-reassign */
                                md['x-amz-server-side-encryption'] = 'aws:kms';
                                md['x-amz-server-side-encryption-aws-kms-key-id'] = keyArn;
                                /* eslint-enable no-param-reassign */
                                recordKeyOnLocations(md, keyArn);
                            },
                            (err, locationsBefore) => next(err, keyArn, locationsBefore),
                        ),
                    (keyArn, locationsBefore, next) => selfCopy(kmsHeaders(keyArn), err => next(err, locationsBefore)),
                ],
                (err, locationsBefore) => {
                    assert.ifError(err);
                    assertDataRewritten(locationsBefore, done);
                },
            );
        });

        it('should check every location of a part copied from several locations', done => {
            const sourceKey = 'mpusource';
            const partBodies = [Buffer.alloc(constants.minimumAllowedPartSize, 'a'), Buffer.from('last part')];
            const body = Buffer.concat(partBodies);
            let keys;
            async.waterfall(
                [
                    next => createKeys(2, next),
                    // A source of two parts, copied as one part: the object
                    // has one part over two locations, and both carry the MD5
                    // of the whole part.
                    (created, next) => {
                        keys = created;
                        return initiateMpu(sourceKey, kmsHeaders(keys[0]), next);
                    },
                    (uploadId, next) =>
                        async.timesSeries(
                            partBodies.length,
                            (i, partDone) =>
                                objectPutPart(
                                    authInfo,
                                    partRequest(sourceKey, uploadId, i + 1, partBodies[i]),
                                    undefined,
                                    log,
                                    err => partDone(err),
                                ),
                            err => next(err, uploadId),
                        ),
                    (uploadId, next) => completeMpu(sourceKey, uploadId, partBodies.map(md5), next),
                    next => initiateMpu(objectKey, kmsHeaders(keys[0]), next),
                    (uploadId, next) =>
                        objectPutCopyPart(
                            authInfo,
                            partRequest(objectKey, uploadId, 1),
                            destBucketName,
                            sourceKey,
                            undefined,
                            log,
                            err => next(err, uploadId),
                        ),
                    (uploadId, next) => completeMpu(objectKey, uploadId, [md5(body)], next),
                    // A metadata-only self-copy records the key on the
                    // locations, so the next copy checks it.
                    next => selfCopy({ ...kmsHeaders(keys[0]), ...replaceMetadataHeaders }, next),
                    next => getLocations(next),
                    (locationsBefore, next) => {
                        assert.strictEqual(locationsBefore.length, 2);
                        assert.strictEqual(locationsBefore[0].dataStoreETag, locationsBefore[1].dataStoreETag);
                        assert(locationsBefore[0].masterKeyId);
                        // The check finds the key only if it reads both
                        // locations to compute the MD5 of the part.
                        return selfCopy(kmsHeaders(keys[1]), err => next(err, locationsBefore));
                    },
                ],
                (err, locationsBefore) => {
                    assert.ifError(err);
                    assertDataRewritten(locationsBefore, done, { expectedBody: body });
                },
            );
        });

        const otherLocationHeaders = {
            'x-amz-metadata-directive': 'REPLACE',
            'x-amz-meta-scal-location-constraint': 'us-east-2',
        };

        it('should decrypt the data with the key its locations record when the copy changes location', done => {
            async.waterfall(
                [
                    next => createKeys(2, next),
                    // The data is encrypted under dataMasterKey, which its
                    // locations record, but the metadata names
                    // metadataMasterKey.
                    // Self-copies made before CLDSRV-910 left objects in this state.
                    ([dataMasterKey, metadataMasterKey], next) =>
                        putObjectWithKeys(
                            { dataMasterKey, metadataMasterKey, recordedMasterKey: dataMasterKey },
                            (err, locationsBefore) => next(err, metadataMasterKey, locationsBefore),
                        ),
                    // The copy keeps metadataMasterKey but moves the object to
                    // another location, so the data is rewritten.
                    (metadataMasterKey, locationsBefore, next) =>
                        selfCopy({ ...kmsHeaders(metadataMasterKey), ...otherLocationHeaders }, err =>
                            next(err, locationsBefore),
                        ),
                ],
                (err, locationsBefore) => {
                    assert.ifError(err);
                    assertDataRewritten(locationsBefore, done);
                },
            );
        });

        it('should decrypt with the key its locations record when an unencrypted copy changes location', done => {
            async.waterfall(
                [
                    next => createKeys(2, next),
                    // The data is encrypted under dataMasterKey, which its
                    // locations record, but the metadata names
                    // metadataMasterKey.
                    // Self-copies made before CLDSRV-910 left objects in this state.
                    ([dataMasterKey, metadataMasterKey], next) =>
                        putObjectWithKeys({ dataMasterKey, metadataMasterKey, recordedMasterKey: dataMasterKey }, next),
                    // The copy has no SSE headers and the bucket no default
                    // encryption: the data is rewritten unencrypted to
                    // another location.
                    (locationsBefore, next) => selfCopy(otherLocationHeaders, err => next(err, locationsBefore)),
                ],
                (err, locationsBefore) => {
                    assert.ifError(err);
                    assertDataRewritten(locationsBefore, done, { encrypted: false });
                },
            );
        });
    });

    describe('multipart self-copy', () => {
        // Copies the object onto itself with a multipart upload under
        // masterKeyId, as `aws s3 cp` does for large objects: one
        // UploadPartCopy per byte range (the whole object without ranges), then
        // CompleteMultipartUpload with the ETags the part copies returned.
        // With concurrent, the part copies run at the same time, as `aws s3 cp`
        // sends them.
        function multipartSelfCopy(masterKeyId, ranges, cb, concurrent = false) {
            return initiateMpu(objectKey, kmsHeaders(masterKeyId), (err, uploadId) => {
                if (err) {
                    return cb(err);
                }
                return (concurrent ? async.times : async.timesSeries)(
                    ranges ? ranges.length : 1,
                    (i, next) => {
                        const headers = ranges ? { 'x-amz-copy-source-range': `bytes=${ranges[i].join('-')}` } : {};
                        return objectPutCopyPart(
                            authInfo,
                            partRequest(objectKey, uploadId, i + 1, undefined, headers),
                            destBucketName,
                            objectKey,
                            undefined,
                            log,
                            (err, xml) => {
                                if (err) {
                                    return next(err);
                                }
                                return parseString(xml, (err, result) =>
                                    next(err, result && result.CopyPartResult.ETag[0].replace(/"/g, '')),
                                );
                            },
                        );
                    },
                    (err, eTags) => (err ? cb(err) : completeMpu(objectKey, uploadId, eTags, cb)),
                );
            });
        }

        it('should copy the original content of an object whose metadata names another key', done => {
            async.waterfall(
                [
                    next => createKeys(2, next),
                    // The data is encrypted under dataMasterKey, but neither
                    // the metadata nor the locations name it.
                    // Self-copies made before CLDSRV-910 left objects in this state.
                    ([dataMasterKey, metadataMasterKey], next) =>
                        putObjectWithKeys(
                            { dataMasterKey, metadataMasterKey, recordedMasterKey: metadataMasterKey },
                            (err, locationsBefore) => next(err, dataMasterKey, locationsBefore),
                        ),
                    // The upload asks for dataMasterKey, the only key that
                    // decrypts the data, which repairs the object.
                    (dataMasterKey, locationsBefore, next) =>
                        multipartSelfCopy(dataMasterKey, null, err => next(err, locationsBefore)),
                ],
                (err, locationsBefore) => {
                    assert.ifError(err);
                    assertDataRewritten(locationsBefore, done);
                },
            );
        });

        it('should decrypt every byte range with the key that decrypts the whole object', done => {
            const body = Buffer.concat([Buffer.alloc(constants.minimumAllowedPartSize, 'a'), Buffer.from('last part')]);
            async.waterfall(
                [
                    next => createKeys(3, next),
                    // The data is encrypted under dataMasterKey, which its
                    // locations record, but the metadata names
                    // metadataMasterKey.
                    // Self-copies made before CLDSRV-910 left objects in this state.
                    ([dataMasterKey, metadataMasterKey, destMasterKey], next) =>
                        putObjectWithKeys(
                            { dataMasterKey, metadataMasterKey, recordedMasterKey: dataMasterKey, body },
                            (err, locationsBefore) => next(err, destMasterKey, locationsBefore),
                        ),
                    // Each part copies a byte range of the object's single
                    // location. The key is found only if the check reads the
                    // whole location, whose MD5 is recorded, not the range.
                    (destMasterKey, locationsBefore, next) =>
                        multipartSelfCopy(
                            destMasterKey,
                            [
                                [0, constants.minimumAllowedPartSize - 1],
                                [constants.minimumAllowedPartSize, body.length - 1],
                            ],
                            err => next(err, locationsBefore),
                        ),
                ],
                (err, locationsBefore) => {
                    assert.ifError(err);
                    assertDataRewritten(locationsBefore, done, { expectedBody: body });
                },
            );
        });

        // Copies an object whose locations record the key that decrypts it, as
        // a metadata-only self-copy leaves them, onto itself in two parts.
        function assertSourceReadOnce(concurrent, done) {
            const body = Buffer.concat([Buffer.alloc(constants.minimumAllowedPartSize, 'a'), Buffer.from('last part')]);
            async.waterfall(
                [
                    next => createKeys(2, next),
                    ([masterKeyId, destMasterKey], next) =>
                        putObjectWithKeys(
                            {
                                dataMasterKey: masterKeyId,
                                metadataMasterKey: masterKeyId,
                                recordedMasterKey: masterKeyId,
                                body,
                            },
                            (err, locationsBefore) => next(err, destMasterKey, locationsBefore),
                        ),
                    (destMasterKey, locationsBefore, next) => {
                        const dataGetSpy = sinon.spy(data, 'get');
                        return multipartSelfCopy(
                            destMasterKey,
                            [
                                [0, constants.minimumAllowedPartSize - 1],
                                [constants.minimumAllowedPartSize, body.length - 1],
                            ],
                            err => next(err, dataGetSpy.callCount, locationsBefore),
                            concurrent,
                        );
                    },
                ],
                (err, dataReads, locationsBefore) => {
                    assert.ifError(err);
                    // One read to check the source, then one per part copy
                    assert.strictEqual(dataReads, 3);
                    assertDataRewritten(locationsBefore, done, { expectedBody: body });
                },
            );
        }

        it('should read the data once to check part copies made one after the other', done =>
            assertSourceReadOnce(false, done));

        it('should read the data once to check part copies made at the same time', done =>
            assertSourceReadOnce(true, done));

        it('should read the data again to check a part copy after a read error', done => {
            async.waterfall(
                [
                    next => createKeys(2, next),
                    ([masterKeyId, destMasterKey], next) =>
                        putObjectWithKeys(
                            {
                                dataMasterKey: masterKeyId,
                                metadataMasterKey: masterKeyId,
                                recordedMasterKey: masterKeyId,
                            },
                            (err, locationsBefore) => next(err, destMasterKey, locationsBefore),
                        ),
                    (destMasterKey, locationsBefore, next) => {
                        sinon
                            .stub(data, 'get')
                            .callThrough()
                            .onFirstCall()
                            .callsFake((...args) => args[args.length - 1](errors.ServiceUnavailable));
                        return multipartSelfCopy(destMasterKey, null, err => {
                            assert(err, 'the part copy must fail');
                            assert.strictEqual(err.message, 'ServiceUnavailable');
                            sinon.restore();
                            return next(null, destMasterKey, locationsBefore);
                        });
                    },
                    (destMasterKey, locationsBefore, next) => {
                        const dataGetSpy = sinon.spy(data, 'get');
                        return multipartSelfCopy(destMasterKey, null, err =>
                            next(err, dataGetSpy.callCount, locationsBefore),
                        );
                    },
                ],
                (err, dataReads, locationsBefore) => {
                    assert.ifError(err);
                    // One read to check the source, then the part copy
                    assert.strictEqual(dataReads, 2);
                    assertDataRewritten(locationsBefore, done);
                },
            );
        });

        it('should refuse the part copy when no key decrypts the data', done => {
            async.waterfall(
                [
                    next => createKeys(3, next),
                    // The data is encrypted under dataMasterKey, but neither
                    // the metadata nor the locations name it.
                    // Self-copies made before CLDSRV-910 left objects in this state.
                    ([dataMasterKey, metadataMasterKey, destMasterKey], next) =>
                        putObjectWithKeys(
                            { dataMasterKey, metadataMasterKey, recordedMasterKey: metadataMasterKey },
                            err => next(err, destMasterKey),
                        ),
                    (destMasterKey, next) => getObjectMD((err, mdBefore) => next(err, destMasterKey, mdBefore)),
                    (destMasterKey, mdBefore, next) => {
                        const dataStoreSize = ds.length;
                        return multipartSelfCopy(destMasterKey, null, copyErr => {
                            assert(copyErr, 'the part copy must fail');
                            assert.strictEqual(copyErr.message, 'InternalError');
                            assert.strictEqual(ds.length, dataStoreSize);
                            return next(null, mdBefore);
                        });
                    },
                    (mdBefore, next) => getObjectMD((err, mdAfter) => next(err, mdBefore, mdAfter)),
                ],
                (err, mdBefore, mdAfter) => {
                    assert.ifError(err);
                    assert.deepStrictEqual(mdAfter, mdBefore);
                    done();
                },
            );
        });

        it('should copy the parts without reading the data first when its locations record no key', done => {
            async.waterfall(
                [
                    next => createKeys(2, next),
                    // A plain put records no key on the locations.
                    ([dataMasterKey, destMasterKey], next) =>
                        putObject(kmsHeaders(dataMasterKey), err => next(err, destMasterKey)),
                    (destMasterKey, next) =>
                        getLocations((err, locationsBefore) => next(err, destMasterKey, locationsBefore)),
                    (destMasterKey, locationsBefore, next) => {
                        const dataGetSpy = sinon.spy(data, 'get');
                        return multipartSelfCopy(destMasterKey, null, err =>
                            next(err, dataGetSpy.callCount, locationsBefore),
                        );
                    },
                ],
                (err, dataReads, locationsBefore) => {
                    assert.ifError(err);
                    // Only the read of the part copy: no check before it.
                    assert.strictEqual(dataReads, 1);
                    assertDataRewritten(locationsBefore, done);
                },
            );
        });
    });
});

describe('_mustRewriteData', () => {
    const mustRewriteData = objectCopy._mustRewriteData;
    let keyArn;
    let otherKeyArn;

    before(done => {
        kms.client.createBucketKey(destBucketName, log, (err, id, arn) => {
            if (err) {
                return done(err);
            }
            keyArn = arn;
            return kms.client.createBucketKey(destBucketName, log, (err, otherId, otherArn) => {
                otherKeyArn = otherArn;
                done(err);
            });
        });
    });

    const encryptedLocation = masterKeyId => ({ key: 1, cipheredDataKey: 'ZGF0YWtleQ==', masterKeyId });

    it('should not rewrite unencrypted data when the destination is not encrypted', () => {
        assert.strictEqual(mustRewriteData([{ key: 1 }], null, log), false);
        assert.strictEqual(mustRewriteData([{ key: 1 }], {}, log), false);
    });

    it('should rewrite encrypted data when the destination is not encrypted', () => {
        const locations = [{ key: 1 }, encryptedLocation(keyArn)];
        assert.strictEqual(mustRewriteData(locations, null, log), true);
        assert.strictEqual(mustRewriteData(locations, {}, log), true);
    });

    it('should not re-encrypt a zero-byte object', () => {
        assert.strictEqual(mustRewriteData([], { algorithm: 'AES256', masterKeyId: keyArn }, log), false);
    });

    it('should re-encrypt a legacy string location', () => {
        assert.strictEqual(
            mustRewriteData([{ key: 'legacyKey' }], { algorithm: 'AES256', masterKeyId: keyArn }, log),
            true,
        );
    });

    it('should not re-encrypt when every location is under the destination key', () => {
        const locations = [encryptedLocation(keyArn), encryptedLocation(keyArn)];
        assert.strictEqual(mustRewriteData(locations, { algorithm: 'aws:kms', masterKeyId: keyArn }, log), false);
    });

    it('should re-encrypt when one location is under another key', () => {
        const locations = [encryptedLocation(keyArn), encryptedLocation(otherKeyArn)];
        assert.strictEqual(mustRewriteData(locations, { algorithm: 'aws:kms', masterKeyId: keyArn }, log), true);
    });

    it('should prefer the configured key of the destination', () => {
        const sse = { algorithm: 'aws:kms', masterKeyId: keyArn, configuredMasterKeyId: otherKeyArn };
        assert.strictEqual(mustRewriteData([encryptedLocation(keyArn)], sse, log), true);
        assert.strictEqual(mustRewriteData([encryptedLocation(otherKeyArn)], sse, log), false);
    });

    it('should re-encrypt when the destination has no key', () => {
        assert.strictEqual(mustRewriteData([encryptedLocation(keyArn)], { algorithm: 'AES256' }, log), true);
    });
});

describe('objectCopy with a bucket policy scoped to key prefixes', () => {
    const bucketName = 'prefixpolicybucket';
    const userAuthInfo = makeAuthInfo(canonicalID, 'user');
    const putPolicyRequest = new DummyRequest({
        bucketName,
        namespace,
        headers: { host: `${bucketName}.s3.amazonaws.com` },
        url: '/',
        socket: {},
        post: JSON.stringify({
            Version: '2012-10-17',
            Statement: [
                {
                    Effect: 'Allow',
                    Principal: '*',
                    Action: ['s3:GetObject', 's3:PutObject'],
                    Resource: `arn:aws:s3:::${bucketName}/allowed/*`,
                },
                {
                    Effect: 'Deny',
                    Principal: '*',
                    Action: 's3:GetObject',
                    Resource: `arn:aws:s3:::${bucketName}/forbidden/*`,
                },
            ],
        }),
    });

    // An IAM user, with the given implicit denies returned by Vault
    function _createUserCopyRequest(destKey, actionImplicitDenies) {
        const request = new DummyRequest({
            bucketName,
            namespace,
            objectKey: destKey,
            headers: {},
            url: `/${bucketName}/${destKey}`,
            socket: {},
        });
        request.actionImplicitDenies = actionImplicitDenies;
        return request;
    }

    before(done => {
        cleanup();
        async.series(
            [
                callback => bucketPut(authInfo, _createBucketPutRequest(bucketName), log, callback),
                callback => bucketPutPolicy(authInfo, putPolicyRequest, log, callback),
                callback =>
                    objectPut(
                        authInfo,
                        versioningTestUtils.createPutObjectRequest(bucketName, 'forbidden/myfile', objData[0]),
                        undefined,
                        log,
                        callback,
                    ),
                callback =>
                    objectPut(
                        authInfo,
                        versioningTestUtils.createPutObjectRequest(bucketName, 'allowed/myfile', objData[1]),
                        undefined,
                        log,
                        callback,
                    ),
            ],
            done,
        );
    });

    after(() => {
        cleanup();
    });

    // IAM allows reading the source, so the bucket policy Deny is what denies it
    it('should deny copying a source denied by the bucket policy to an allowed destination', done => {
        const request = _createUserCopyRequest('allowed/myfile-copy', { objectGet: false, objectPut: true });
        objectCopy(userAuthInfo, request, bucketName, 'forbidden/myfile', undefined, log, err => {
            assert(err, 'expected the copy to be denied');
            assert.strictEqual(err.is.AccessDenied, true);
            done();
        });
    });

    // IAM allows nothing, so the bucket policy Allow is what allows it
    it('should allow copying a source allowed by the bucket policy to an allowed destination', done => {
        const request = _createUserCopyRequest('allowed/myfile-copy', { objectGet: true, objectPut: true });
        objectCopy(userAuthInfo, request, bucketName, 'allowed/myfile', undefined, log, err => {
            assert.ifError(err);
            done();
        });
    });
});

describe('objectCopy with a bucket policy on the source version ID', () => {
    const bucketName = 'versionidpolicybucket';
    const sourceKey = 'doc';
    const userAuthInfo = makeAuthInfo(canonicalID, 'user');
    const enableRequest = versioningTestUtils.createBucketPutVersioningReq(bucketName, 'Enabled');
    // The version IDs as the client sees them
    const versionIds = [];

    // An IAM user without identity policy: Vault returns an implicit deny
    // for both the source read and the destination write
    function _createUserCopyRequest() {
        const request = new DummyRequest({
            bucketName,
            namespace,
            objectKey: 'doc-copy',
            headers: {},
            url: `/${bucketName}/doc-copy`,
            query: {},
            socket: {},
        });
        request.actionImplicitDenies = { objectGet: true, objectGetVersion: true, objectPut: true };
        return request;
    }

    function _putObject(body, callback) {
        objectPut(
            authInfo,
            versioningTestUtils.createPutObjectRequest(bucketName, sourceKey, body),
            undefined,
            log,
            (err, resHeaders) => {
                if (err) {
                    return callback(err);
                }
                versionIds.push(resHeaders['x-amz-version-id']);
                return callback();
            },
        );
    }

    // PutBucketPolicy does not accept s3:VersionId as a condition key, but a
    // stored policy can still carry it, so it is written directly
    function _setBucketPolicy(callback) {
        const bucketArn = `arn:aws:s3:::${bucketName}`;
        const policy = {
            Version: '2012-10-17',
            Statement: [
                {
                    Effect: 'Allow',
                    Principal: '*',
                    Action: ['s3:GetObject', 's3:GetObjectVersion', 's3:PutObject'],
                    Resource: `${bucketArn}/*`,
                },
                {
                    Effect: 'Deny',
                    Principal: '*',
                    Action: ['s3:GetObject', 's3:GetObjectVersion'],
                    Resource: `${bucketArn}/*`,
                    Condition: {
                        StringEquals: { 's3:VersionId': versionIds[0] },
                    },
                },
            ],
        };
        metadata.getBucket(bucketName, log, (err, bucket) => {
            if (err) {
                return callback(err);
            }
            bucket.setBucketPolicy(policy);
            return metadata.updateBucket(bucketName, bucket, log, callback);
        });
    }

    before(done => {
        cleanup();
        async.series(
            [
                callback => bucketPut(authInfo, _createBucketPutRequest(bucketName), log, callback),
                callback => bucketPutVersioning(authInfo, enableRequest, log, callback),
                callback => _putObject(objData[0], callback),
                callback => _putObject(objData[1], callback),
                callback => _setBucketPolicy(callback),
            ],
            done,
        );
    });

    after(() => {
        cleanup();
    });

    it('should deny copying the version denied by the bucket policy', done => {
        const request = _createUserCopyRequest();
        objectCopy(userAuthInfo, request, bucketName, sourceKey, versionIds[0], log, err => {
            assert(err, 'expected the copy to be denied');
            assert.strictEqual(err.is.AccessDenied, true);
            done();
        });
    });

    it('should allow copying a version not denied by the bucket policy', done => {
        const request = _createUserCopyRequest();
        objectCopy(userAuthInfo, request, bucketName, sourceKey, versionIds[1], log, err => {
            assert.ifError(err);
            done();
        });
    });
});

describe('objectCopy of a specific source version', () => {
    const ownBucketName = 'ownversionbucket';
    const policyBucketName = 'policyversionbucket';
    const sharedBucketName = 'sharedversionbucket';
    const otherBucketName = 'otherversionbucket';
    const otherAuthInfo = makeAuthInfo('accessKey2');
    const userAuthInfo = makeAuthInfo(canonicalID, 'user');
    const otherUserAuthInfo = makeAuthInfo('accessKey2', 'user');
    const enableRequest = versioningTestUtils.createBucketPutVersioningReq(policyBucketName, 'Enabled');
    // The version IDs of the policy bucket source, as the client sees them
    const versionIds = [];

    function _createPutPolicyRequest(bucketName, statement) {
        return new DummyRequest({
            bucketName,
            namespace,
            headers: { host: `${bucketName}.s3.amazonaws.com` },
            url: '/',
            socket: {},
            post: JSON.stringify({
                Version: '2012-10-17',
                Statement: [statement],
            }),
        });
    }

    function _createUserCopyRequest(bucketName, actionImplicitDenies) {
        const request = new DummyRequest({
            bucketName,
            namespace,
            objectKey: 'copy',
            headers: {},
            url: `/${bucketName}/copy`,
            query: {},
            socket: {},
        });
        request.actionImplicitDenies = actionImplicitDenies;
        return request;
    }

    function _putObject(bucketName, body, callback) {
        objectPut(
            authInfo,
            versioningTestUtils.createPutObjectRequest(bucketName, 'secret', body),
            undefined,
            log,
            (err, resHeaders) => callback(err, resHeaders),
        );
    }

    before(done => {
        cleanup();
        async.series(
            [
                callback => bucketPut(authInfo, _createBucketPutRequest(ownBucketName), log, callback),
                callback => _putObject(ownBucketName, objData[0], callback),
                callback => bucketPut(authInfo, _createBucketPutRequest(policyBucketName), log, callback),
                callback => bucketPutVersioning(authInfo, enableRequest, log, callback),
                callback =>
                    _putObject(policyBucketName, objData[0], (err, resHeaders) => {
                        versionIds.push(resHeaders?.['x-amz-version-id']);
                        callback(err);
                    }),
                callback =>
                    _putObject(policyBucketName, objData[1], (err, resHeaders) => {
                        versionIds.push(resHeaders?.['x-amz-version-id']);
                        callback(err);
                    }),
                callback =>
                    bucketPutPolicy(
                        authInfo,
                        _createPutPolicyRequest(policyBucketName, {
                            Effect: 'Deny',
                            Principal: '*',
                            Action: 's3:GetObjectVersion',
                            Resource: `arn:aws:s3:::${policyBucketName}/*`,
                        }),
                        log,
                        callback,
                    ),
                callback => bucketPut(authInfo, _createBucketPutRequest(sharedBucketName), log, callback),
                callback => _putObject(sharedBucketName, objData[0], callback),
                callback =>
                    bucketPutPolicy(
                        authInfo,
                        _createPutPolicyRequest(sharedBucketName, {
                            Effect: 'Allow',
                            Principal: '*',
                            Action: ['s3:GetObject', 's3:GetObjectVersion'],
                            Resource: `arn:aws:s3:::${sharedBucketName}/*`,
                        }),
                        log,
                        callback,
                    ),
                callback => bucketPut(otherAuthInfo, _createBucketPutRequest(otherBucketName), log, callback),
            ],
            done,
        );
    });

    after(() => {
        cleanup();
    });

    it('should deny a null version copy when IAM does not allow reading the source version', done => {
        const request = _createUserCopyRequest(ownBucketName, { objectGetVersion: true, objectPut: false });
        objectCopy(userAuthInfo, request, ownBucketName, 'secret', 'null', log, err => {
            assert(err, 'expected the copy to be denied');
            assert.strictEqual(err.is.AccessDenied, true);
            done();
        });
    });

    it('should allow a null version copy when IAM allows reading the source version', done => {
        const request = _createUserCopyRequest(ownBucketName, { objectGetVersion: false, objectPut: false });
        objectCopy(userAuthInfo, request, ownBucketName, 'secret', 'null', log, err => {
            assert.ifError(err);
            done();
        });
    });

    it('should return InvalidArgument for a malformed source version ID', done => {
        const request = _createUserCopyRequest(ownBucketName, { objectGetVersion: false, objectPut: false });
        objectCopy(userAuthInfo, request, ownBucketName, 'secret', 'invalid', log, err => {
            assert(err, 'expected the copy to fail');
            assert.strictEqual(err.is.InvalidArgument, true);
            done();
        });
    });

    it('should deny copying a version when the bucket policy denies s3:GetObjectVersion', done => {
        const request = _createUserCopyRequest(policyBucketName, { objectGetVersion: false, objectPut: false });
        objectCopy(userAuthInfo, request, policyBucketName, 'secret', versionIds[0], log, err => {
            assert(err, 'expected the copy to be denied');
            assert.strictEqual(err.is.AccessDenied, true);
            done();
        });
    });

    it('should allow copying the latest version when the bucket policy denies s3:GetObjectVersion', done => {
        const request = _createUserCopyRequest(policyBucketName, { objectGet: false, objectPut: false });
        objectCopy(userAuthInfo, request, policyBucketName, 'secret', undefined, log, err => {
            assert.ifError(err);
            done();
        });
    });

    it('should deny a cross-account null version copy when IAM does not allow reading the source version', done => {
        const request = _createUserCopyRequest(otherBucketName, { objectGetVersion: true, objectPut: false });
        objectCopy(otherUserAuthInfo, request, sharedBucketName, 'secret', 'null', log, err => {
            assert(err, 'expected the copy to be denied');
            assert.strictEqual(err.is.AccessDenied, true);
            done();
        });
    });

    it('should allow a cross-account null version copy when IAM allows reading the source version', done => {
        const request = _createUserCopyRequest(otherBucketName, { objectGetVersion: false, objectPut: false });
        objectCopy(otherUserAuthInfo, request, sharedBucketName, 'secret', 'null', log, err => {
            assert.ifError(err);
            done();
        });
    });
});
