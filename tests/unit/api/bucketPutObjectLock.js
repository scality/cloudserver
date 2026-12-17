const assert = require('assert');

const { bucketPut } = require('../../../lib/api/bucketPut');
const bucketPutObjectLock = require('../../../lib/api/bucketPutObjectLock');
const { cleanup, DummyRequestLogger, makeAuthInfo } = require('../helpers');
const metadata = require('../../../lib/metadata/wrapper');

const log = new DummyRequestLogger();
const authInfo = makeAuthInfo('accessKey1');
const bucketName = 'bucketputobjectlockbucket';
const bucketPutRequest = {
    bucketName,
    headers: { host: `${bucketName}.s3.amazonaws.com` },
    url: '/',
    actionImplicitDenies: false,
};

const objectLockXml =
    '<ObjectLockConfiguration ' +
    'xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
    '<ObjectLockEnabled>Enabled</ObjectLockEnabled>' +
    '<Rule><DefaultRetention>' +
    '<Mode>GOVERNANCE</Mode>' +
    '<Days>1</Days>' +
    '</DefaultRetention></Rule>' +
    '</ObjectLockConfiguration>';

const putObjLockRequest = {
    bucketName,
    headers: { host: `${bucketName}.s3.amazonaws.com` },
    post: objectLockXml,
    actionImplicitDenies: false,
};

const expectedObjectLockConfig = {
    rule: {
        mode: 'GOVERNANCE',
        days: 1,
    },
};

describe('putBucketObjectLock API', () => {
    before(() => cleanup());

    describe('without Object Lock enabled on bucket', () => {
        beforeEach(done => bucketPut(authInfo, bucketPutRequest, log, done));
        afterEach(() => cleanup());

        it('should return InvalidBucketState error', done => {
            bucketPutObjectLock(authInfo, putObjLockRequest, log, err => {
                assert.strictEqual(err.is.InvalidBucketState, true);
                done();
            });
        });
    });

    describe('with Object Lock enabled on bucket', () => {
        const bucketObjLockRequest = Object.assign({}, bucketPutRequest, {
            headers: { 'x-amz-bucket-object-lock-enabled': 'true' },
        });

        beforeEach(done => bucketPut(authInfo, bucketObjLockRequest, log, done));
        afterEach(() => cleanup());

        it("should update a bucket's metadata with object lock config", done => {
            bucketPutObjectLock(authInfo, putObjLockRequest, log, err => {
                assert.ifError(err);
                return metadata.getBucket(bucketName, log, (err, bucket) => {
                    assert.ifError(err);
                    const bucketObjectLockConfig = bucket.getObjectLockConfiguration();
                    assert.deepStrictEqual(bucketObjectLockConfig, expectedObjectLockConfig);
                    return done();
                });
            });
        });

        it('should not change the object lock config of a pull replication sink', done => {
            metadata.getBucket(bucketName, log, (err, bucket) => {
                assert.ifError(err);
                bucket.setPullReplicationSinks({ 'dr-1': {} });
                metadata.updateBucket(bucketName, bucket, log, err => {
                    assert.ifError(err);
                    const request = { ...putObjLockRequest, apiMethod: 'bucketPutObjectLock' };
                    bucketPutObjectLock(authInfo, request, log, err => {
                        assert.strictEqual(err?.message, 'InvalidBucketState');
                        return metadata.getBucket(bucketName, log, (err, bucket) => {
                            assert.ifError(err);
                            assert.strictEqual(bucket.getObjectLockConfiguration(), undefined);
                            return done();
                        });
                    });
                });
            });
        });
    });
});
