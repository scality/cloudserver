const assert = require('assert');
const { promisify } = require('util');
const {
    S3Client,
    CreateBucketCommand,
    DeleteBucketCommand,
    DeleteObjectCommand,
    HeadObjectCommand,
    ListObjectVersionsCommand,
    PutBucketVersioningCommand,
    PutObjectCommand,
} = require('@aws-sdk/client-s3');

const withV4 = require('../support/withV4');
const getConfig = require('../support/config');
const { removeAllVersions, versioningEnabled, versioningSuspended } = require('../../lib/utility/versioning-util');

const removeAllVersionsAsync = promisify(removeAllVersions);

// bucketd cannot check a condition atomically: conditional writes are refused there
const backendSupports = process.env.S3METADATA !== 'scality';

const key = 'conditional-versioned-key';

async function sendStatus(s3, command) {
    try {
        const res = await s3.send(command);
        return { status: 200, res };
    } catch (err) {
        return { status: err.$metadata?.httpStatusCode, code: err.name };
    }
}

describe('PUT object with conditional headers in a versioned bucket', function testSuite() {
    this.timeout(120000);

    withV4(sigCfg => {
        let s3;
        let bucket;

        const put = (body, extra = {}) =>
            sendStatus(s3, new PutObjectCommand({ Bucket: bucket, Key: key, Body: body, ...extra }));

        async function versions() {
            const res = await s3.send(new ListObjectVersionsCommand({ Bucket: bucket }));
            return { versions: res.Versions || [], markers: res.DeleteMarkers || [] };
        }

        async function etag() {
            const res = await s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key }));
            return res.ETag;
        }

        beforeEach(async () => {
            s3 = new S3Client(getConfig('default', sigCfg));
            bucket = `conditional-versioned-${Date.now()}`;
            await s3.send(new CreateBucketCommand({ Bucket: bucket }));
            await s3.send(
                new PutBucketVersioningCommand({ Bucket: bucket, VersioningConfiguration: versioningEnabled }),
            );
        });

        afterEach(async () => {
            await removeAllVersionsAsync({ Bucket: bucket });
            await s3.send(new DeleteBucketCommand({ Bucket: bucket }));
        });

        if (!backendSupports) {
            it('should answer 501 and leave the object untouched for every conditional write', async () => {
                await put('first');
                const res = await put('second', { IfNoneMatch: '*' });
                assert.strictEqual(res.status, 501);
                assert.strictEqual((await versions()).versions.length, 1);
            });
            return;
        }

        it('should create a version with IfNoneMatch star when the current version is a delete marker', async () => {
            await put('first');
            await s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: key }));
            const res = await put('after delete', { IfNoneMatch: '*' });
            assert.strictEqual(res.status, 200);
            assert(res.res.VersionId);
            const { versions: v, markers } = await versions();
            assert.strictEqual(v.length, 2);
            assert.strictEqual(markers.length, 1);
        });

        it('should return 412 with IfNoneMatch star when a current version exists, and add no version', async () => {
            await put('first');
            const res = await put('second', { IfNoneMatch: '*' });
            assert.strictEqual(res.status, 412);
            assert.strictEqual((await versions()).versions.length, 1);
        });

        it('should return 404 with IfMatch when the current version is a delete marker', async () => {
            await put('first');
            const tag = await etag();
            await s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: key }));
            const res = await put('second', { IfMatch: tag });
            assert.strictEqual(res.status, 404);
            assert.strictEqual(res.code, 'NoSuchKey');
            assert.strictEqual((await versions()).versions.length, 1);
        });

        it('should apply IfMatch to the current version in a suspended bucket', async () => {
            await put('versioned');
            await s3.send(
                new PutBucketVersioningCommand({ Bucket: bucket, VersioningConfiguration: versioningSuspended }),
            );
            const tag = await etag();
            assert.strictEqual((await put('null version', { IfMatch: tag })).status, 200);
            const stale = await put('stale', { IfMatch: tag });
            assert.strictEqual(stale.status, 412);
            assert.strictEqual((await put('null version 2', { IfMatch: await etag() })).status, 200);
        });
    });
});
