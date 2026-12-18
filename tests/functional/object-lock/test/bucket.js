const assert = require('assert');

const {
    bucketName,
    CLEANUP_TIMEOUT,
    cleanupAll,
    createBucket,
    createLockBucket,
    expectStatus,
    getLockConfig,
    headObject,
    itSkipOnS3C,
    NS,
    putLockConfig,
    putObject,
    req,
    soon,
    track,
} = require('../lib/helpers');

const getVersioning = bucket => req({ method: 'GET', bucket, query: { versioning: '' } });
const putVersioning = (bucket, status) =>
    req({
        method: 'PUT',
        bucket,
        query: { versioning: '' },
        body: `<VersioningConfiguration ${NS}><Status>${status}</Status></VersioningConfiguration>`,
    });
async function expectVersioningEnabled(bucket) {
    const versioning = await getVersioning(bucket);
    expectStatus(versioning, 200);
    assert.match(versioning.body, /<Status>Enabled<\/Status>/);
}

async function expectLockEnabled(bucket) {
    const lockConfig = await getLockConfig(bucket);
    expectStatus(lockConfig, 200);
    assert.match(lockConfig.body, /<ObjectLockEnabled>Enabled<\/ObjectLockEnabled>/);
    return lockConfig;
}

/** Create a bucket with a raw request, with the lock header exactly as given (undefined: no header). */
async function rawCreate(tag, lockHeader) {
    const bucket = track(bucketName(tag));
    const headers = { 'x-amz-bucket-object-lock-enabled': lockHeader };
    const res = await req({ method: 'PUT', bucket, headers });
    return { bucket, res };
}

describe('Object Lock: buckets', () => {
    after(async function cleanup() {
        this.timeout(CLEANUP_TIMEOUT);
        await cleanupAll();
    });

    describe('CreateBucket: x-amz-bucket-object-lock-enabled header', () => {
        const cases = [
            ['true', true],
            ['True', true],
            ['TRUE', true],
            ['false', false],
            ['invalid', false],
            ['', false],
        ];
        for (const [value, locked] of cases) {
            const outcome = locked ? 'lock enabled and versioning Enabled' : 'no lock and unversioned';
            it(`should create a bucket with ${outcome} for header "${value}"`, async () => {
                const { bucket, res } = await rawCreate('hdr', value);
                expectStatus(res, 200);
                if (locked) {
                    await expectVersioningEnabled(bucket);
                    const lockConfig = await expectLockEnabled(bucket);
                    assert.doesNotMatch(lockConfig.body, /<Rule>/);
                    return;
                }
                const versioning = await getVersioning(bucket);
                expectStatus(versioning, 200);
                assert.doesNotMatch(versioning.body, /<Status>/);
                expectStatus(await getLockConfig(bucket), 404, 'ObjectLockConfigurationNotFoundError');
            });
        }

        it('should create a bucket without lock and unversioned when there is no lock header', async () => {
            const { bucket, res } = await rawCreate('nohdr');
            expectStatus(res, 200);
            const versioning = await getVersioning(bucket);
            expectStatus(versioning, 200);
            assert.doesNotMatch(versioning.body, /<Status>/);
            expectStatus(await getLockConfig(bucket), 404, 'ObjectLockConfigurationNotFoundError');
        });
    });

    describe('Lock bucket: versioning interplay', () => {
        let bucket;
        beforeEach(async () => {
            bucket = await createLockBucket('vers');
        });

        it('should refuse Suspended versioning on a lock bucket with 409 InvalidBucketState', async () => {
            expectStatus(await putVersioning(bucket, 'Suspended'), 409, 'InvalidBucketState');
            await expectVersioningEnabled(bucket);
        });

        // S3C-11797: S3C returns 409 InvalidBucketState.
        itSkipOnS3C('should accept Enabled versioning again on a lock bucket', async () => {
            expectStatus(await putVersioning(bucket, 'Enabled'), 200);
            await expectVersioningEnabled(bucket);
        });
    });

    describe('GetObjectLockConfiguration / PutObjectLockConfiguration: missing bucket or no lock', () => {
        it('should return 404 ObjectLockConfigurationNotFoundError on a versioned bucket without lock', async () => {
            const bucket = await createBucket('nolockv', { versioning: true });
            expectStatus(await getLockConfig(bucket), 404, 'ObjectLockConfigurationNotFoundError');
        });

        it('should return 404 NoSuchBucket on GET when the bucket does not exist', async () => {
            expectStatus(await getLockConfig(bucketName('missing')), 404, 'NoSuchBucket');
        });

        it('should return 404 NoSuchBucket on PUT when the bucket does not exist', async () => {
            expectStatus(await putLockConfig(bucketName('missing'), {}), 404, 'NoSuchBucket');
        });
    });

    describe('PutObjectLockConfiguration: enabling lock on an existing bucket', () => {
        it('should refuse lock on an unversioned bucket with 409 InvalidBucketState', async () => {
            const bucket = await createBucket('exun');
            expectStatus(await putLockConfig(bucket, {}), 409, 'InvalidBucketState');
            expectStatus(await getLockConfig(bucket), 404, 'ObjectLockConfigurationNotFoundError');
        });

        // S3C-11797: S3C refuses Object Lock on an existing bucket.
        itSkipOnS3C('should enable lock on a versioned bucket', async () => {
            const bucket = await createBucket('exver', { versioning: true });
            expectStatus(await putLockConfig(bucket, {}), 200);
            await expectLockEnabled(bucket);
        });

        // S3C-11797: S3C refuses Object Lock on an existing bucket.
        itSkipOnS3C('should refuse Suspended versioning after lock was enabled on an existing bucket', async () => {
            const bucket = await createBucket('exsus', { versioning: true });
            expectStatus(await putLockConfig(bucket, {}), 200);
            expectStatus(await putVersioning(bucket, 'Suspended'), 409, 'InvalidBucketState');
            await expectVersioningEnabled(bucket);
        });

        // S3C-11797: S3C refuses Object Lock on an existing bucket.
        itSkipOnS3C('should enable lock with a rule on a versioned bucket', async () => {
            const bucket = await createBucket('exrule', { versioning: true });
            expectStatus(await putLockConfig(bucket, { mode: 'GOVERNANCE', days: 1 }), 200);
            const lockConfig = await getLockConfig(bucket);
            expectStatus(lockConfig, 200);
            assert.match(
                lockConfig.body,
                /<Rule><DefaultRetention><Mode>GOVERNANCE<\/Mode><Days>1<\/Days><\/DefaultRetention><\/Rule>/,
            );
        });

        it('should refuse lock on a versioning Suspended bucket with 409 InvalidBucketState', async () => {
            const bucket = await createBucket('exsp', { versioning: true });
            expectStatus(await putVersioning(bucket, 'Suspended'), 200);
            expectStatus(await putLockConfig(bucket, {}), 409, 'InvalidBucketState');
            expectStatus(await getLockConfig(bucket), 404, 'ObjectLockConfigurationNotFoundError');
        });
    });

    describe('DeleteBucket on a lock bucket', () => {
        it('should delete an empty lock bucket', async () => {
            const bucket = await createLockBucket('delempty');
            expectStatus(await req({ method: 'DELETE', bucket }), 204);
            expectStatus(await getLockConfig(bucket), 404, 'NoSuchBucket');
        });

        it('should refuse to delete a lock bucket with a locked object with 409 BucketNotEmpty', async () => {
            const bucket = await createLockBucket('delfull');
            const putResult = await putObject(bucket, 'k', {
                headers: {
                    'x-amz-object-lock-mode': 'GOVERNANCE',
                    'x-amz-object-lock-retain-until-date': soon(3600),
                },
            });
            expectStatus(putResult, 200);
            expectStatus(await req({ method: 'DELETE', bucket }), 409, 'BucketNotEmpty');
            expectStatus(await getLockConfig(bucket), 200);
            expectStatus(await headObject(bucket, 'k'), 200);
        });
    });

    describe('PutObjectLockConfiguration: x-amz-bucket-object-lock-token', () => {
        it('should ignore a random x-amz-bucket-object-lock-token on a lock bucket', async () => {
            const bucket = await createLockBucket('token');
            expectStatus(
                await putLockConfig(bucket, {}, { 'x-amz-bucket-object-lock-token': 'not-a-real-token' }),
                200,
            );
            await expectLockEnabled(bucket);
        });
    });
});
