const assert = require('assert');
const { promisify } = require('util');
const {
    S3Client,
    AbortMultipartUploadCommand,
    CompleteMultipartUploadCommand,
    CopyObjectCommand,
    CreateBucketCommand,
    CreateMultipartUploadCommand,
    DeleteBucketCommand,
    DeleteObjectCommand,
    DeleteObjectsCommand,
    DeleteObjectTaggingCommand,
    GetBucketVersioningCommand,
    GetObjectLockConfigurationCommand,
    HeadObjectCommand,
    PutBucketTaggingCommand,
    PutBucketVersioningCommand,
    PutObjectAclCommand,
    PutObjectCommand,
    PutObjectLegalHoldCommand,
    PutObjectLockConfigurationCommand,
    PutObjectRetentionCommand,
    PutObjectTaggingCommand,
    UploadPartCommand,
    UploadPartCopyCommand,
} = require('@aws-sdk/client-s3');

const checkError = require('../../lib/utility/checkError');
const { hasColdStorage } = require('../../lib/utility/test-utils');
const getConfig = require('../support/config');
const { fakeMetadataArchive, isNullKeyMetadataV1 } = require('../utils/init');
const metadata = require('../../../../../lib/metadata/wrapper');
const { DummyRequestLogger } = require('../../../../unit/helpers');

const bucketName = `pull-replication-bucket-${Date.now()}`;
const log = new DummyRequestLogger();
const getBucket = promisify(metadata.getBucket.bind(metadata));
const updateBucket = promisify(metadata.updateBucket.bind(metadata));

// the markers are written by the D/R bootstrap in practice, never through the S3 API
async function setMarkers(sources, sinks) {
    const bucket = await getBucket(bucketName, log);
    if (sources) {
        bucket.setPullReplicationSources(sources);
    }
    if (sinks) {
        bucket.setPullReplicationSinks(sinks);
    }
    await updateBucket(bucketName, bucket, log);
}

async function assertInvalidBucketState(promise) {
    try {
        await promise;
    } catch (err) {
        checkError(err, 'InvalidBucketState', 409);
        return;
    }
    throw new Error('Expected InvalidBucketState error');
}

describe('pull replication markers', () => {
    let s3;

    const putVersioning = Status =>
        s3.send(new PutBucketVersioningCommand({ Bucket: bucketName, VersioningConfiguration: { Status } }));

    const assertVersioning = async status => {
        const data = await s3.send(new GetBucketVersioningCommand({ Bucket: bucketName }));
        assert.strictEqual(data.Status, status);
    };

    before(async () => {
        s3 = new S3Client(getConfig('default', { signatureVersion: 'v4' }));
        await promisify(metadata.setup.bind(metadata))();
    });

    afterEach(async () => {
        await setMarkers(undefined, {});
        await s3.send(new DeleteBucketCommand({ Bucket: bucketName }));
    });

    describe('on a bucket without markers', () => {
        beforeEach(async () => {
            await s3.send(new CreateBucketCommand({ Bucket: bucketName }));
            await putVersioning('Enabled');
        });

        it('should suspend versioning', async () => {
            await putVersioning('Suspended');
            await assertVersioning('Suspended');
        });
    });

    describe('on a source bucket', () => {
        beforeEach(async () => {
            await s3.send(new CreateBucketCommand({ Bucket: bucketName }));
            await putVersioning('Enabled');
            await setMarkers({ 'dr-1': {} }, undefined);
        });

        it('should not suspend versioning', async () => {
            await assertInvalidBucketState(putVersioning('Suspended'));
            await assertVersioning('Enabled');
        });

        it('should not enable versioning', async () => {
            await assertInvalidBucketState(putVersioning('Enabled'));
        });

        it('should keep the marker through another bucket update', async () => {
            await s3.send(
                new PutBucketTaggingCommand({
                    Bucket: bucketName,
                    Tagging: { TagSet: [{ Key: 'key', Value: 'value' }] },
                }),
            );
            await assertInvalidBucketState(putVersioning('Suspended'));
        });
    });

    describe('on a sink bucket', () => {
        beforeEach(async () => {
            await s3.send(new CreateBucketCommand({ Bucket: bucketName }));
            await putVersioning('Enabled');
            await setMarkers(undefined, { 'dr-1': {} });
        });

        it('should not suspend versioning', async () => {
            await assertInvalidBucketState(putVersioning('Suspended'));
            await assertVersioning('Enabled');
        });

        it('should not enable versioning', async () => {
            await assertInvalidBucketState(putVersioning('Enabled'));
        });
    });

    describe('on a sink bucket with object lock', () => {
        const objectName = 'object';
        let versionId;

        beforeEach(async () => {
            await s3.send(new CreateBucketCommand({ Bucket: bucketName, ObjectLockEnabledForBucket: true }));
            ({ VersionId: versionId } = await s3.send(new PutObjectCommand({ Bucket: bucketName, Key: objectName })));
            await setMarkers(undefined, { 'dr-1': {} });
        });

        afterEach(async () => {
            await setMarkers(undefined, {});
            await s3.send(new DeleteObjectCommand({ Bucket: bucketName, Key: objectName, VersionId: versionId }));
        });

        it('should not put an object retention', async () => {
            await assertInvalidBucketState(
                s3.send(
                    new PutObjectRetentionCommand({
                        Bucket: bucketName,
                        Key: objectName,
                        Retention: { Mode: 'GOVERNANCE', RetainUntilDate: new Date(Date.now() + 24 * 3600 * 1000) },
                    }),
                ),
            );
            const data = await s3.send(new HeadObjectCommand({ Bucket: bucketName, Key: objectName }));
            assert.strictEqual(data.ObjectLockMode, undefined);
        });

        it('should not put an object legal hold', async () => {
            await assertInvalidBucketState(
                s3.send(
                    new PutObjectLegalHoldCommand({
                        Bucket: bucketName,
                        Key: objectName,
                        LegalHold: { Status: 'ON' },
                    }),
                ),
            );
            const data = await s3.send(new HeadObjectCommand({ Bucket: bucketName, Key: objectName }));
            assert.strictEqual(data.ObjectLockLegalHoldStatus, undefined);
        });

        it('should not put an object lock configuration', async () => {
            await assertInvalidBucketState(
                s3.send(
                    new PutObjectLockConfigurationCommand({
                        Bucket: bucketName,
                        ObjectLockConfiguration: {
                            ObjectLockEnabled: 'Enabled',
                            Rule: { DefaultRetention: { Mode: 'GOVERNANCE', Days: 1 } },
                        },
                    }),
                ),
            );
            const data = await s3.send(new GetObjectLockConfigurationCommand({ Bucket: bucketName }));
            assert.strictEqual(data.ObjectLockConfiguration.Rule, undefined);
        });
    });

    describe('client writes refused on a sink bucket', () => {
        const objectName = 'object';
        let uploadId;

        beforeEach(async () => {
            await s3.send(new CreateBucketCommand({ Bucket: bucketName }));
            await s3.send(new PutObjectCommand({ Bucket: bucketName, Key: objectName }));
            ({ UploadId: uploadId } = await s3.send(
                new CreateMultipartUploadCommand({ Bucket: bucketName, Key: objectName }),
            ));
            await setMarkers(undefined, { 'dr-1': {} });
        });

        afterEach(async () => {
            await setMarkers(undefined, {});
            await s3.send(new AbortMultipartUploadCommand({ Bucket: bucketName, Key: objectName, UploadId: uploadId }));
            await s3.send(new DeleteObjectCommand({ Bucket: bucketName, Key: objectName }));
        });

        const writes = {
            'put an object': () => new PutObjectCommand({ Bucket: bucketName, Key: objectName, Body: 'new' }),
            'copy an object into the bucket': () =>
                new CopyObjectCommand({ Bucket: bucketName, Key: 'copy', CopySource: `${bucketName}/${objectName}` }),
            'create a multipart upload': () =>
                new CreateMultipartUploadCommand({ Bucket: bucketName, Key: objectName }),
            'upload a part': () =>
                new UploadPartCommand({
                    Bucket: bucketName,
                    Key: objectName,
                    UploadId: uploadId,
                    PartNumber: 1,
                    Body: 'part',
                }),
            'copy a part into the bucket': () =>
                new UploadPartCopyCommand({
                    Bucket: bucketName,
                    Key: objectName,
                    UploadId: uploadId,
                    PartNumber: 1,
                    CopySource: `${bucketName}/${objectName}`,
                }),
            'complete a multipart upload': () =>
                new CompleteMultipartUploadCommand({
                    Bucket: bucketName,
                    Key: objectName,
                    UploadId: uploadId,
                    MultipartUpload: { Parts: [{ PartNumber: 1, ETag: 'etag' }] },
                }),
            'delete an object': () => new DeleteObjectCommand({ Bucket: bucketName, Key: objectName }),
            'put object tags': () =>
                new PutObjectTaggingCommand({
                    Bucket: bucketName,
                    Key: objectName,
                    Tagging: { TagSet: [{ Key: 'key', Value: 'value' }] },
                }),
            'delete object tags': () => new DeleteObjectTaggingCommand({ Bucket: bucketName, Key: objectName }),
            'put an object ACL': () =>
                new PutObjectAclCommand({ Bucket: bucketName, Key: objectName, ACL: 'public-read' }),
            'delete the bucket': () => new DeleteBucketCommand({ Bucket: bucketName }),
            'delete objects': () =>
                new DeleteObjectsCommand({ Bucket: bucketName, Delete: { Objects: [{ Key: objectName }] } }),
        };

        Object.entries(writes).forEach(([write, command]) => {
            it(`should not ${write}`, async () => {
                await assertInvalidBucketState(s3.send(command()));
                await s3.send(new HeadObjectCommand({ Bucket: bucketName, Key: objectName }));
            });
        });

        describe('restore from a cold location', () => {
            const itIfRestore = isNullKeyMetadataV1 || !hasColdStorage ? it.skip : it;

            const withVersionId = command => {
                command.middlewareStack.add(
                    next => args => {
                        // eslint-disable-next-line no-param-reassign
                        args.request.headers['x-scal-s3-version-id'] = '';
                        return next(args);
                    },
                    { step: 'build' },
                );
                return command;
            };

            beforeEach(async () => {
                const archive = {
                    archiveInfo: {},
                    restoreRequestedAt: new Date(0).toString(),
                    restoreRequestedDays: 5,
                };
                await fakeMetadataArchive(bucketName, objectName, undefined, archive);
            });

            itIfRestore('should put an object', async () => {
                await s3.send(
                    withVersionId(new PutObjectCommand({ Bucket: bucketName, Key: objectName, Body: 'restored' })),
                );
            });

            itIfRestore('should complete a multipart upload', async () => {
                const { UploadId } = await s3.send(
                    withVersionId(new CreateMultipartUploadCommand({ Bucket: bucketName, Key: objectName })),
                );
                const { ETag } = await s3.send(
                    withVersionId(
                        new UploadPartCommand({
                            Bucket: bucketName,
                            Key: objectName,
                            UploadId,
                            PartNumber: 1,
                            Body: 'restored',
                        }),
                    ),
                );
                await s3.send(
                    withVersionId(
                        new CompleteMultipartUploadCommand({
                            Bucket: bucketName,
                            Key: objectName,
                            UploadId,
                            MultipartUpload: { Parts: [{ PartNumber: 1, ETag }] },
                        }),
                    ),
                );
            });
        });
    });
});
