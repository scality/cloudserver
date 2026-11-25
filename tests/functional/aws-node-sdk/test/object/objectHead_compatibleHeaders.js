const assert = require('assert');

const withV4 = require('../support/withV4');
const BucketUtility = require('../../lib/utility/bucket-util');
const { PutObjectCommand, HeadObjectCommand } = require('@aws-sdk/client-s3');

const bucketName = 'objectheadtestheaders';
const objectName = 'someObject';

describe(
    'HEAD object, compatibility headers [Cache-Control, ' +
        'Content-Disposition, Content-Encoding, Content-Language, Expires]',
    () => {
        withV4(sigCfg => {
            let bucketUtil;
            let s3;
            const cacheControl = 'max-age=86400';
            const contentDisposition = 'attachment; filename="fname.ext";';
            const contentEncoding = 'gzip,aws-chunked';
            const contentLanguage = 'en-US';
            // AWS Node SDK requires Date object, ISO-8601 string, or
            // a UNIX timestamp for Expires header
            const expires = new Date();

            before(() => {
                bucketUtil = new BucketUtility('default', sigCfg);
                s3 = bucketUtil.s3;
                return bucketUtil
                    .empty(bucketName)
                    .then(() => bucketUtil.deleteOne(bucketName))
                    .catch(err => {
                        if (err.name !== 'NoSuchBucket') {
                            process.stdout.write(`${err}\n`);
                            throw err;
                        }
                    })
                    .then(() => bucketUtil.createOne(bucketName))
                    .then(() => {
                        const params = {
                            Bucket: bucketName,
                            Key: objectName,
                            CacheControl: cacheControl,
                            ContentDisposition: contentDisposition,
                            ContentEncoding: contentEncoding,
                            ContentLanguage: contentLanguage,
                            Expires: expires,
                        };
                        return s3.send(new PutObjectCommand(params));
                    });
            });

            after(async () => {
                process.stdout.write('deleting bucket');
                await bucketUtil.empty(bucketName);
                await bucketUtil.deleteOne(bucketName);
            });

            it('should return additional headers if specified in objectPUT ' + 'request', done => {
                s3.send(new HeadObjectCommand({ Bucket: bucketName, Key: objectName }))
                    .then(res => {
                        assert.strictEqual(res.CacheControl, cacheControl);
                        assert.strictEqual(res.ContentDisposition, contentDisposition);
                        // Should remove V4 streaming value 'aws-chunked'
                        // to be compatible with AWS behavior
                        assert.strictEqual(res.ContentEncoding, 'gzip');
                        assert.strictEqual(res.ContentLanguage, contentLanguage);
                        assert.strictEqual(res.Expires.toGMTString(), expires.toGMTString());
                        return done();
                    })
                    .catch(err => {
                        process.stdout.write(`Error on headObject: ${err}\n`);
                        return done(err);
                    });
            });
        });
    },
);
