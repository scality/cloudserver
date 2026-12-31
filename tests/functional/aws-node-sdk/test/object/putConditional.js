const assert = require('assert');
const { CreateBucketCommand, PutObjectCommand, GetObjectCommand, HeadObjectCommand } = require('@aws-sdk/client-s3');

const withV4 = require('../support/withV4');
const BucketUtility = require('../../lib/utility/bucket-util');

// bucketd cannot check a condition atomically: conditional writes are refused there
const backendSupports = process.env.S3METADATA !== 'scality';

const key = 'conditional-put-key';

async function sendStatus(s3, command) {
    try {
        const res = await s3.send(command);
        return { status: 200, res };
    } catch (err) {
        return { status: err.$metadata?.httpStatusCode, code: err.name };
    }
}

describe('PUT object with conditional headers', () => {
    withV4(sigCfg => {
        let bucketUtil;
        let s3;
        let bucket;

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
            bucket = `conditional-put-${Date.now()}`;
            await s3.send(new CreateBucketCommand({ Bucket: bucket }));
        });

        afterEach(async () => {
            await bucketUtil.empty(bucket);
            await bucketUtil.deleteOne(bucket);
        });

        if (!backendSupports) {
            it('should answer 501 and leave the object untouched for every conditional write', async () => {
                assert.strictEqual((await put('first')).status, 200);
                const tag = await etag();
                for (const extra of [{ IfNoneMatch: '*' }, { IfMatch: tag }, { IfMatch: '"0"' }]) {
                    const res = await put('second', extra);
                    assert.strictEqual(res.status, 501, JSON.stringify(extra));
                    assert.strictEqual(res.code, 'NotImplemented');
                }
                assert.strictEqual(await read(), 'first');
            });
            return;
        }

        it('should create an object with IfNoneMatch star', async () => {
            assert.strictEqual((await put('only writer', { IfNoneMatch: '*' })).status, 200);
            assert.strictEqual(await read(), 'only writer');
        });

        it('should return 412 PreconditionFailed with IfNoneMatch star on an existing object', async () => {
            await put('first writer');
            const res = await put('second writer', { IfNoneMatch: '*' });
            assert.strictEqual(res.status, 412);
            assert.strictEqual(res.code, 'PreconditionFailed');
            assert.strictEqual(await read(), 'first writer');
        });

        it('should let exactly one of sixteen concurrent IfNoneMatch puts succeed', async () => {
            const results = await Promise.all(
                Array.from({ length: 16 }, (_, i) => put(`writer ${i}`, { IfNoneMatch: '*' })),
            );
            const winners = results.filter(r => r.status === 200);
            assert.strictEqual(winners.length, 1, JSON.stringify(results.map(r => r.status)));
            results.filter(r => r.status !== 200).forEach(r => assert([412, 409].includes(r.status)));
        });

        it('should replace an object with IfMatch and its ETag', async () => {
            await put('version A');
            assert.strictEqual((await put('version B', { IfMatch: await etag() })).status, 200);
            assert.strictEqual(await read(), 'version B');
        });

        it('should return 412 with IfMatch and a stale ETag', async () => {
            await put('version A');
            const stale = await etag();
            await put('version B');
            const res = await put('version C', { IfMatch: stale });
            assert.strictEqual(res.status, 412);
            assert.strictEqual(await read(), 'version B');
        });

        it('should return 404 NoSuchKey with IfMatch on a missing key', async () => {
            const res = await put('created anyway', { IfMatch: '"00000000000000000000000000000000"' });
            assert.strictEqual(res.status, 404);
            assert.strictEqual(res.code, 'NoSuchKey');
        });

        it('should let exactly one of sixteen concurrent IfMatch puts with the same ETag succeed', async () => {
            await put('version A');
            const tag = await etag();
            const results = await Promise.all(
                Array.from({ length: 16 }, (_, i) => put(`writer ${i}`, { IfMatch: tag })),
            );
            assert.strictEqual(results.filter(r => r.status === 200).length, 1);
            results.filter(r => r.status !== 200).forEach(r => assert([412, 409].includes(r.status)));
        });

        it('should return 501 for If-None-Match with an ETag', async () => {
            await put('version A');
            const res = await put('version B', { IfNoneMatch: await etag() });
            assert.strictEqual(res.status, 501);
            assert.strictEqual(await read(), 'version A');
        });

        it('should return 501 for If-Match star', async () => {
            await put('version A');
            const res = await put('version B', { IfMatch: '*' });
            assert.strictEqual(res.status, 501);
            assert.strictEqual(await read(), 'version A');
        });

        it('should accept an unquoted ETag and a list of ETags in If-Match', async () => {
            await put('version A');
            const unquoted = (await etag()).replace(/"/g, '');
            assert.strictEqual((await put('version B', { IfMatch: unquoted })).status, 200);
            const tag = await etag();
            const list = `"00000000000000000000000000000000", ${tag}`;
            assert.strictEqual((await put('version C', { IfMatch: list })).status, 200);
            assert.strictEqual(await read(), 'version C');
        });

        it('should return 404 or 412 when both headers are sent', async () => {
            let res = await put('version A', { IfNoneMatch: '*', IfMatch: '"00000000000000000000000000000000"' });
            assert.strictEqual(res.status, 404);
            await put('version A');
            res = await put('version B', { IfNoneMatch: '*', IfMatch: await etag() });
            assert.strictEqual(res.status, 412);
            assert.strictEqual(await read(), 'version A');
        });

        it('should overwrite without conditional headers', async () => {
            await put('version A');
            assert.strictEqual((await put('version B')).status, 200);
            assert.strictEqual(await read(), 'version B');
        });
    });
});
