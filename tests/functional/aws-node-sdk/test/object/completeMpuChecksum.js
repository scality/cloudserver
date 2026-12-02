'use strict';

const assert = require('assert');
const {
    CreateBucketCommand,
    CreateMultipartUploadCommand,
    UploadPartCommand,
    CompleteMultipartUploadCommand,
    HeadObjectCommand,
    DeleteBucketCommand,
} = require('@aws-sdk/client-s3');

const withV4 = require('../support/withV4');
const BucketUtility = require('../../lib/utility/bucket-util');
const { describeIfChecksums } = require('../../lib/utility/test-utils');
const { algorithms } = require('../../../../../lib/api/apiUtils/integrity/validateChecksums');

const bucket = `mpu-complete-checksum-${Date.now()}`;
const partBody = Buffer.from('I am a part body for complete-MPU testing', 'utf8');

// All AWS-valid (algorithm, type) pairs for an MPU. CompleteMPU should
// surface the resulting final-object checksum and ChecksumType in the
// response for every combination here, plus the implicit default.
const COMBOS = [
    { algo: 'CRC32', type: 'FULL_OBJECT' },
    { algo: 'CRC32', type: 'COMPOSITE' },
    { algo: 'CRC32C', type: 'FULL_OBJECT' },
    { algo: 'CRC32C', type: 'COMPOSITE' },
    { algo: 'CRC64NVME', type: 'FULL_OBJECT' },
    { algo: 'SHA1', type: 'COMPOSITE' },
    { algo: 'SHA256', type: 'COMPOSITE' },
];

const tagField = algo => `Checksum${algo}`;

describeIfChecksums('CompleteMultipartUpload final-object checksum', () =>
    withV4(sigCfg => {
        let bucketUtil;
        let s3;

        before(async () => {
            bucketUtil = new BucketUtility('default', sigCfg);
            s3 = bucketUtil.s3;
            await s3.send(new CreateBucketCommand({ Bucket: bucket }));
        });

        after(async () => {
            await bucketUtil.empty(bucket);
            await s3.send(new DeleteBucketCommand({ Bucket: bucket }));
        });

        COMBOS.forEach(({ algo, type }) => {
            const field = tagField(algo);
            it(`should return ${algo}/${type} on CompleteMPU response`, async () => {
                const key = `complete-${algo.toLowerCase()}-${type.toLowerCase()}-${Date.now()}`;
                const partChecksum = await algorithms[algo.toLowerCase()].digest(partBody);

                const create = await s3.send(
                    new CreateMultipartUploadCommand({
                        Bucket: bucket,
                        Key: key,
                        ChecksumAlgorithm: algo,
                        ChecksumType: type,
                    }),
                );

                const uploadPart = await s3.send(
                    new UploadPartCommand({
                        Bucket: bucket,
                        Key: key,
                        UploadId: create.UploadId,
                        PartNumber: 1,
                        Body: partBody,
                        [field]: partChecksum,
                    }),
                );

                const complete = await s3.send(
                    new CompleteMultipartUploadCommand({
                        Bucket: bucket,
                        Key: key,
                        UploadId: create.UploadId,
                        MultipartUpload: {
                            Parts: [
                                {
                                    PartNumber: 1,
                                    ETag: uploadPart.ETag,
                                    [field]: partChecksum,
                                },
                            ],
                        },
                    }),
                );

                assert(complete[field], `expected ${field} in CompleteMPU response, got: ${JSON.stringify(complete)}`);
                assert.strictEqual(complete.ChecksumType, type);
                if (type === 'COMPOSITE') {
                    assert(
                        complete[field].endsWith('-1'),
                        `expected -1 suffix for 1-part COMPOSITE, got ${complete[field]}`,
                    );
                } else {
                    assert(
                        !complete[field].includes('-'),
                        `FULL_OBJECT value should have no suffix, got ${complete[field]}`,
                    );
                }

                // HeadObject with ChecksumMode=ENABLED must surface the same
                // value that CompleteMPU returned for FULL_OBJECT MPUs.
                // COMPOSITE storage is deferred, so HeadObject leaves the field absent — matching
                // cloudserver's current intentional skip.
                const head = await s3.send(
                    new HeadObjectCommand({
                        Bucket: bucket,
                        Key: key,
                        ChecksumMode: 'ENABLED',
                    }),
                );
                if (type === 'FULL_OBJECT') {
                    assert.strictEqual(
                        head[field],
                        complete[field],
                        `HeadObject ${field} should match CompleteMPU response`,
                    );
                    assert.strictEqual(head.ChecksumType, type);
                } else {
                    assert.strictEqual(
                        head[field],
                        undefined,
                        `COMPOSITE storage is deferred; HeadObject should not surface ${field}`,
                    );
                    assert.strictEqual(head.ChecksumType, undefined);
                }
            });
        });

        it('should return CRC64NVME/FULL_OBJECT on CompleteMPU when CreateMPU sent no checksum headers', async () => {
            const key = `complete-default-${Date.now()}`;

            const create = await s3.send(
                new CreateMultipartUploadCommand({
                    Bucket: bucket,
                    Key: key,
                }),
            );

            const uploadPart = await s3.send(
                new UploadPartCommand({
                    Bucket: bucket,
                    Key: key,
                    UploadId: create.UploadId,
                    PartNumber: 1,
                    Body: partBody,
                }),
            );

            const complete = await s3.send(
                new CompleteMultipartUploadCommand({
                    Bucket: bucket,
                    Key: key,
                    UploadId: create.UploadId,
                    MultipartUpload: {
                        Parts: [{ PartNumber: 1, ETag: uploadPart.ETag }],
                    },
                }),
            );

            assert(
                complete.ChecksumCRC64NVME,
                `expected ChecksumCRC64NVME for default MPU, got: ${JSON.stringify(complete)}`,
            );
            assert.strictEqual(complete.ChecksumType, 'FULL_OBJECT');

            // Default MPU is FULL_OBJECT — checksum is persisted, so
            // HeadObject must return the same value.
            const head = await s3.send(
                new HeadObjectCommand({
                    Bucket: bucket,
                    Key: key,
                    ChecksumMode: 'ENABLED',
                }),
            );
            assert.strictEqual(head.ChecksumCRC64NVME, complete.ChecksumCRC64NVME);
            assert.strictEqual(head.ChecksumType, 'FULL_OBJECT');
        });

        describe('SDK-style checksum forwarding', () => {
            let fwdS3;
            const checksumFields = [
                'ChecksumCRC32',
                'ChecksumCRC32C',
                'ChecksumCRC64NVME',
                'ChecksumSHA1',
                'ChecksumSHA256',
            ];
            // explicit algorithms + the no-algorithm default (null)
            const configs = ['CRC32', 'CRC32C', 'CRC64NVME', 'SHA1', 'SHA256', null];

            before(() => {
                // WHEN_REQUIRED: the SDK sends a per-part checksum only when we
                // explicitly provide one, and nothing for the default MPU.
                fwdS3 = new BucketUtility('default', {
                    ...sigCfg,
                    requestChecksumCalculation: 'WHEN_REQUIRED',
                    responseChecksumValidation: 'WHEN_REQUIRED',
                }).s3;
            });

            configs.forEach(algo => {
                const label = algo || 'no algorithm (default)';
                it(`should forward the UploadPart checksum and complete (${label})`, async () => {
                    const key = `complete-forward-${(algo || 'default').toLowerCase()}-${Date.now()}`;
                    const create = await fwdS3.send(
                        new CreateMultipartUploadCommand({
                            Bucket: bucket,
                            Key: key,
                            ...(algo ? { ChecksumAlgorithm: algo } : {}),
                        }),
                    );

                    const uploadParams = {
                        Bucket: bucket,
                        Key: key,
                        UploadId: create.UploadId,
                        PartNumber: 1,
                        Body: partBody,
                    };
                    // Explicit-algo MPUs require the matching per-part checksum.
                    if (algo) {
                        uploadParams[tagField(algo)] = await algorithms[algo.toLowerCase()].digest(partBody);
                    }
                    const uploadPart = await fwdS3.send(new UploadPartCommand(uploadParams));

                    // Forward whatever checksum the UploadPart response surfaced.
                    const completedPart = { PartNumber: 1, ETag: uploadPart.ETag };
                    checksumFields.forEach(f => {
                        if (uploadPart[f] !== undefined) {
                            completedPart[f] = uploadPart[f];
                        }
                    });

                    const complete = await fwdS3.send(
                        new CompleteMultipartUploadCommand({
                            Bucket: bucket,
                            Key: key,
                            UploadId: create.UploadId,
                            MultipartUpload: { Parts: [completedPart] },
                        }),
                    );
                    const expectedField = algo ? tagField(algo) : 'ChecksumCRC64NVME';
                    assert(
                        complete[expectedField],
                        `expected ${expectedField} on CompleteMPU response, got: ${JSON.stringify(complete)}`,
                    );
                });
            });
        });

        // AWS S3 rejects any per-part
        // Checksum<X> field on a default MPU (one created without an
        // explicit ChecksumAlgorithm) with InvalidPart — even when the
        // field matches the implicit CRC64NVME algorithm and value.
        describe('default MPU rejects per-part Checksum fields', () => {
            async function setupDefaultMpu() {
                const key = `complete-default-rejects-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
                const create = await s3.send(new CreateMultipartUploadCommand({ Bucket: bucket, Key: key }));
                const uploadPart = await s3.send(
                    new UploadPartCommand({
                        Bucket: bucket,
                        Key: key,
                        UploadId: create.UploadId,
                        PartNumber: 1,
                        Body: partBody,
                    }),
                );
                return { key, uploadId: create.UploadId, eTag: uploadPart.ETag };
            }

            async function assertInvalidPart(promise) {
                await assert.rejects(promise, err => {
                    assert.strictEqual(
                        err.name,
                        'InvalidPart',
                        `expected InvalidPart, got ${err.name}: ${err.message}`,
                    );
                    return true;
                });
            }

            it('should return InvalidPart when Part includes matching ChecksumCRC64NVME (correct value)', async () => {
                const { key, uploadId, eTag } = await setupDefaultMpu();
                const crc64 = await algorithms.crc64nvme.digest(partBody);
                await assertInvalidPart(
                    s3.send(
                        new CompleteMultipartUploadCommand({
                            Bucket: bucket,
                            Key: key,
                            UploadId: uploadId,
                            MultipartUpload: {
                                Parts: [{ PartNumber: 1, ETag: eTag, ChecksumCRC64NVME: crc64 }],
                            },
                        }),
                    ),
                );
            });

            it('should return InvalidPart when Part includes a non-matching algorithm field', async () => {
                const { key, uploadId, eTag } = await setupDefaultMpu();
                const crc32 = await algorithms.crc32.digest(partBody);
                await assertInvalidPart(
                    s3.send(
                        new CompleteMultipartUploadCommand({
                            Bucket: bucket,
                            Key: key,
                            UploadId: uploadId,
                            MultipartUpload: {
                                Parts: [{ PartNumber: 1, ETag: eTag, ChecksumCRC32: crc32 }],
                            },
                        }),
                    ),
                );
            });
        });
    }),
);
