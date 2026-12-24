const assert = require('assert');
const {
    AbortMultipartUploadCommand,
    CompleteMultipartUploadCommand,
    CreateBucketCommand,
    CreateMultipartUploadCommand,
    GetObjectCommand,
    HeadObjectCommand,
    ListPartsCommand,
    PutObjectCommand,
    UploadPartCommand,
} = require('@aws-sdk/client-s3');

const withV4 = require('../support/withV4');
const BucketUtility = require('../../lib/utility/bucket-util');

// bucketd cannot check a condition atomically: conditional writes are refused there
const backendSupports = process.env.S3METADATA !== 'scality';

const key = 'conditional-mpu-key';

async function sendStatus(s3, command) {
    try {
        const res = await s3.send(command);
        return { status: 200, res };
    } catch (err) {
        return { status: err.$metadata?.httpStatusCode, code: err.name };
    }
}

describe('Complete MPU with conditional headers', () => {
    withV4(sigCfg => {
        let bucketUtil;
        let s3;
        let bucket;
        let openUploads;

        async function openUpload(body) {
            const { UploadId } = await s3.send(new CreateMultipartUploadCommand({ Bucket: bucket, Key: key }));
            openUploads.push(UploadId);
            const { ETag } = await s3.send(
                new UploadPartCommand({ Bucket: bucket, Key: key, UploadId, PartNumber: 1, Body: body }),
            );
            return { UploadId, parts: [{ ETag, PartNumber: 1 }] };
        }

        async function complete(upload, extra = {}) {
            const res = await sendStatus(
                s3,
                new CompleteMultipartUploadCommand({
                    Bucket: bucket,
                    Key: key,
                    UploadId: upload.UploadId,
                    MultipartUpload: { Parts: upload.parts },
                    ...extra,
                }),
            );
            if (res.status === 200) {
                openUploads = openUploads.filter(id => id !== upload.UploadId);
            }
            return res;
        }

        const put = (body, extra = {}) =>
            sendStatus(s3, new PutObjectCommand({ Bucket: bucket, Key: key, Body: body, ...extra }));

        async function read() {
            const res = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: key }));
            return res.Body.transformToString();
        }

        async function etag() {
            const res = await s3.send(new HeadObjectCommand({ Bucket: bucket, Key: key }));
            return res.ETag;
        }

        beforeEach(async () => {
            bucketUtil = new BucketUtility('default', sigCfg);
            s3 = bucketUtil.s3;
            bucket = `conditional-mpu-${Date.now()}`;
            openUploads = [];
            await s3.send(new CreateBucketCommand({ Bucket: bucket }));
        });

        afterEach(async () => {
            for (const UploadId of openUploads) {
                await s3.send(new AbortMultipartUploadCommand({ Bucket: bucket, Key: key, UploadId }));
            }
            await bucketUtil.empty(bucket);
            await bucketUtil.deleteOne(bucket);
        });

        if (!backendSupports) {
            it('should answer 501 and leave the object untouched for every conditional write', async () => {
                await put('first');
                const upload = await openUpload('multipart');
                for (const extra of [{ IfNoneMatch: '*' }, { IfMatch: await etag() }]) {
                    const res = await complete(upload, extra);
                    assert.strictEqual(res.status, 501, JSON.stringify(extra));
                }
                assert.strictEqual(await read(), 'first');
            });
            return;
        }

        it('should complete with IfNoneMatch star on a new key', async () => {
            const upload = await openUpload('multipart writer');
            assert.strictEqual((await complete(upload, { IfNoneMatch: '*' })).status, 200);
            assert.strictEqual(await read(), 'multipart writer');
        });

        it('should return 412 when the key was put while the upload was open, and keep the upload', async () => {
            const upload = await openUpload('multipart writer');
            await put('first writer');
            const res = await complete(upload, { IfNoneMatch: '*' });
            assert.strictEqual(res.status, 412);
            assert.strictEqual(res.code, 'PreconditionFailed');
            assert.strictEqual(await read(), 'first writer');
            const parts = await s3.send(new ListPartsCommand({ Bucket: bucket, Key: key, UploadId: upload.UploadId }));
            assert.strictEqual(parts.Parts.length, 1);
        });

        it('should complete with IfMatch and the current ETag', async () => {
            await put('version A');
            const upload = await openUpload('multipart version B');
            assert.strictEqual((await complete(upload, { IfMatch: await etag() })).status, 200);
            assert.strictEqual(await read(), 'multipart version B');
        });

        it('should return 412 with IfMatch and a stale ETag', async () => {
            await put('version A');
            const upload = await openUpload('multipart version B');
            const res = await complete(upload, { IfMatch: '"00000000000000000000000000000000"' });
            assert.strictEqual(res.status, 412);
            assert.strictEqual(await read(), 'version A');
        });

        it('should return 404 with IfMatch on a missing key', async () => {
            const upload = await openUpload('multipart writer');
            const res = await complete(upload, { IfMatch: '"00000000000000000000000000000000"' });
            assert.strictEqual(res.status, 404);
            assert.strictEqual(res.code, 'NoSuchKey');
        });

        it('should put with IfNoneMatch star while an upload is open on the key', async () => {
            await openUpload('multipart writer');
            assert.strictEqual((await put('single put', { IfNoneMatch: '*' })).status, 200);
            assert.strictEqual(await read(), 'single put');
        });
    });
});
