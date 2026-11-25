const assert = require('assert');
const {
    CreateBucketCommand,
    CreateMultipartUploadCommand,
    UploadPartCommand,
    CompleteMultipartUploadCommand,
    GetObjectCommand,
} = require('@aws-sdk/client-s3');

const withV4 = require('../support/withV4');
const BucketUtility = require('../../lib/utility/bucket-util');

const bucketName = 'testgetmpubucket';

describe(
    'GET multipart upload object [Cache-Control, Content-Disposition, ' +
        'Content-Encoding, Content-Language, Expires headers]',
    () => {
        withV4(sigCfg => {
            let bucketUtil;
            let s3;
            const cacheControl = 'max-age=86400';
            const contentDisposition = 'attachment; filename="fname.ext";';
            const contentLanguage = 'en-US';
            // AWS Node SDK requires Date object, ISO-8601 string, or
            // a UNIX timestamp for Expires header
            const expires = new Date();

            before(() => {
                bucketUtil = new BucketUtility('default', sigCfg);
                s3 = bucketUtil.s3;
                return bucketUtil
                    .empty(bucketName)
                    .then(() => {
                        process.stdout.write('deleting bucket, just in case\n');
                        return bucketUtil.deleteOne(bucketName);
                    })
                    .catch(err => {
                        if (err.name !== 'NoSuchBucket') {
                            process.stdout.write(`${err}\n`);
                            throw err;
                        }
                    })
                    .then(() => {
                        process.stdout.write('creating bucket\n');
                        return s3.send(new CreateBucketCommand({ Bucket: bucketName }));
                    })
                    .catch(err => {
                        process.stdout.write(`Error in before: ${err}\n`);
                        throw err;
                    });
            });
            after(() => {
                process.stdout.write('Emptying bucket\n');
                return bucketUtil
                    .empty(bucketName)
                    .then(() => {
                        process.stdout.write('Deleting bucket\n');
                        return bucketUtil.deleteOne(bucketName);
                    })
                    .catch(err => {
                        process.stdout.write('Error in after\n');
                        throw err;
                    });
            });

            // The V4 streaming value 'aws-chunked' should be removed, in any
            // position, to be compatible with AWS behavior
            [
                { sent: 'aws-chunked,gzip', expected: 'gzip' },
                { sent: 'gzip,aws-chunked', expected: 'gzip' },
                { sent: 'aws-chunked', expected: undefined },
            ].forEach(({ sent, expected }) => {
                it(
                    'should return additional headers when get request is performed ' +
                        `on MPU, when they are specified in creation of MPU (${sent})`,
                    async () => {
                        const key = `key-${sent}`;
                        const { UploadId } = await s3.send(
                            new CreateMultipartUploadCommand({
                                Bucket: bucketName,
                                Key: key,
                                CacheControl: cacheControl,
                                ContentDisposition: contentDisposition,
                                ContentEncoding: sent,
                                ContentLanguage: contentLanguage,
                                Expires: expires,
                            }),
                        );
                        const { ETag } = await s3.send(
                            new UploadPartCommand({
                                Bucket: bucketName,
                                Key: key,
                                PartNumber: 1,
                                UploadId,
                            }),
                        );
                        await s3.send(
                            new CompleteMultipartUploadCommand({
                                Bucket: bucketName,
                                Key: key,
                                UploadId,
                                MultipartUpload: {
                                    Parts: [{ ETag, PartNumber: 1 }],
                                },
                            }),
                        );
                        const res = await s3.send(
                            new GetObjectCommand({
                                Bucket: bucketName,
                                Key: key,
                            }),
                        );
                        assert.strictEqual(res.CacheControl, cacheControl);
                        assert.strictEqual(res.ContentDisposition, contentDisposition);
                        assert.strictEqual(res.ContentEncoding, expected);
                        assert.strictEqual(res.ContentLanguage, contentLanguage);
                        assert.strictEqual(res.Expires.toGMTString(), expires.toGMTString());
                    },
                );
            });
        });
    },
);
