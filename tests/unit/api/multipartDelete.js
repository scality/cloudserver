const assert = require('assert');
const async = require('async');
const { parseString } = require('xml2js');
const sinon = require('sinon');
const { errors } = require('@scality/arsenal');

const { cleanup, DummyRequestLogger } = require('../helpers');
const { config } = require('../../../lib/Config');
const metadata = require('../../../lib/metadata/wrapper');
const { data } = require('../../../lib/data/wrapper');
const DummyRequest = require('../DummyRequest');
const { bucketPut } = require('../../../lib/api/bucketPut');
const initiateMultipartUpload = require('../../../lib/api/initiateMultipartUpload');
const multipartDelete = require('../../../lib/api/multipartDelete');
const objectPutPart = require('../../../lib/api/objectPutPart');
const { makeAuthInfo } = require('../helpers');

const bucketName = 'multipartdeletebucket';
const log = new DummyRequestLogger();
const authInfo = makeAuthInfo('accessKey1');

const namespace = 'default';
const bucketPutRequest = {
    bucketName,
    namespace,
    headers: { host: `${bucketName}.s3.amazonaws.com` },
    url: '/',
    actionImplicitDenies: false,
};
const objectKey = 'testObject';
const initiateRequest = {
    bucketName,
    namespace,
    objectKey,
    headers: { host: `${bucketName}.s3.amazonaws.com` },
    url: `/${objectKey}?uploads`,
    actionImplicitDenies: false,
};
const eastLocation = 'us-east-1';
const westLocation = 'scality-internal-file';

function _createAndAbortMpu(usEastSetting, fakeUploadID, locationConstraint, callback) {
    let uploadId;
    config.locationConstraints['us-east-1'].legacyAwsBehavior = usEastSetting;
    const post =
        '<?xml version="1.0" encoding="UTF-8"?>' +
        '<CreateBucketConfiguration ' +
        'xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
        `<LocationConstraint>${locationConstraint}</LocationConstraint>` +
        '</CreateBucketConfiguration>';
    const testBucketPutRequest = Object.assign({ post }, bucketPutRequest);
    async.waterfall(
        [
            next => bucketPut(authInfo, testBucketPutRequest, log, next),
            (corsHeaders, next) => initiateMultipartUpload(authInfo, initiateRequest, log, next),
            (result, corsHeaders, next) => parseString(result, next),
            (json, next) => {
                // use uploadId parsed from initiateMpu request to construct
                // uploadPart and deleteMpu requests
                uploadId = json.InitiateMultipartUploadResult.UploadId[0];
                const partBody = Buffer.from('I am a part\n', 'utf8');
                const partRequest = new DummyRequest(
                    {
                        bucketName,
                        namespace,
                        objectKey,
                        headers: { host: `${bucketName}.s3.amazonaws.com` },
                        url: `/${objectKey}?partNumber=1&uploadId=${uploadId}`,
                        query: {
                            partNumber: '1',
                            uploadId,
                        },
                        actionImplicitDenies: false,
                    },
                    partBody,
                );
                const testUploadId = fakeUploadID ? 'nonexistinguploadid' : uploadId;
                const deleteMpuRequest = {
                    bucketName,
                    namespace,
                    objectKey,
                    headers: { host: `${bucketName}.s3.amazonaws.com` },
                    url: `/${objectKey}?uploadId=${testUploadId}`,
                    query: { uploadId: testUploadId },
                    actionImplicitDenies: false,
                };
                next(null, partRequest, deleteMpuRequest);
            },
            (partRequest, deleteMpuRequest, next) =>
                objectPutPart(authInfo, partRequest, undefined, log, err => {
                    if (err) {
                        return next(err);
                    }
                    return next(null, deleteMpuRequest);
                }),
            (deleteMpuRequest, next) => multipartDelete(authInfo, deleteMpuRequest, log, next),
        ],
        err => callback(err, uploadId),
    );
}

describe('Multipart Delete API', () => {
    beforeEach(() => {
        cleanup();
    });
    afterEach(() => {
        // set back to original
        config.locationConstraints['us-east-1'].legacyAwsBehavior = true;
        cleanup();
        sinon.restore();
    });

    it('should not return error if mpu exists with uploadId and at least one part', done => {
        _createAndAbortMpu(true, false, eastLocation, err => {
            assert.ifError(err);
            done(err);
        });
    });

    it(
        'should still not return error if uploadId does not exist on ' +
            'multipart abort call, in region other than us-east-1',
        done => {
            _createAndAbortMpu(true, true, westLocation, err => {
                assert.ifError(err);
                done(err);
            });
        },
    );

    it(
        'bucket created in us-east-1: should return 404 if uploadId does not ' +
            'exist and legacyAwsBehavior set to true',
        done => {
            _createAndAbortMpu(true, true, eastLocation, err => {
                assert.strictEqual(err.is.NoSuchUpload, true);
                done();
            });
        },
    );

    it(
        'bucket created in us-east-1: should return no error ' +
            'if uploadId does not exist and legacyAwsBehavior set to false',
        done => {
            _createAndAbortMpu(false, true, eastLocation, err => {
                assert.strictEqual(err, null, `Expected no error, got ${err}`);
                done();
            });
        },
    );

    it('should notify metadata of the abort with bucket, key and uploadId', done => {
        const spy = sinon.spy(metadata, 'abortMPU');
        _createAndAbortMpu(true, false, eastLocation, (err, uploadId) => {
            assert.ifError(err);
            assert(spy.calledOnce);
            assert(spy.calledWith(bucketName, objectKey, uploadId));
            done();
        });
    });

    it('should fail the abort before aborting data if metadata abortMPU returns an error', done => {
        sinon.stub(metadata, 'abortMPU').callsFake((bucket, key, id, log, cb) => cb(errors.InternalError));
        const dataAbortSpy = sinon.spy(data, 'abortMPU');
        _createAndAbortMpu(true, false, eastLocation, err => {
            assert(err && err.is.InternalError, `Expected InternalError, got ${err}`);
            assert(dataAbortSpy.notCalled);
            done();
        });
    });
});
