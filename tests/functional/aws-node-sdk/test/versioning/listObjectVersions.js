const assert = require('assert');
const { promisify } = require('util');
const {
    S3Client,
    CreateBucketCommand,
    DeleteBucketCommand,
    PutBucketVersioningCommand,
    PutObjectCommand,
    DeleteObjectCommand,
    ListObjectVersionsCommand,
} = require('@aws-sdk/client-s3');
const { versioning } = require('@scality/arsenal');

const withV4 = require('../support/withV4');
const getConfig = require('../support/config');
const { removeAllVersions } = require('../../lib/utility/versioning-util');

const bucket = `versioning-bucket-${Date.now()}`;
const removeAllVersionsAsync = promisify(removeAllVersions);

const resultElements = ['VersionId', 'IsLatest', 'LastModified', 'Owner'];
const versionResultElements = ['ETag', 'Size', 'StorageClass'];
const describeMongoDB = process.env.S3METADATA === 'mongodb' ? describe : describe.skip;

function _assertResultElements(entry, type) {
    const elements = type === 'DeleteMarker' ? resultElements : resultElements.concat(versionResultElements);

    elements.forEach(elem => {
        assert.notStrictEqual(entry[elem], undefined, `Expected ${elem} in result but did not find it`);
        if (elem === 'Owner') {
            assert(entry.Owner.ID, 'Expected Owner ID but did not find it');
            assert(entry.Owner.DisplayName, 'Expected Owner DisplayName but did not find it');
        }
    });
}

describeMongoDB('MongoDB version listing timestamps', () => {
    withV4(sigCfg => {
        const Bucket = `${bucket}-timestamps`;
        const Key = 'object';
        let s3;

        beforeEach(async () => {
            s3 = new S3Client(getConfig('default', sigCfg));
            await s3.send(new CreateBucketCommand({ Bucket }));
            await s3.send(new PutBucketVersioningCommand({ Bucket, VersioningConfiguration: { Status: 'Enabled' } }));
        });

        afterEach(async () => {
            await removeAllVersionsAsync({ Bucket });
            await s3.send(new DeleteBucketCommand({ Bucket }));
        });

        function assertLastModifiedMatchesVersionId(entries) {
            let previousTimestamp = Infinity;
            for (const entry of entries) {
                const rawVersionId = versioning.VersionID.decode(entry.VersionId);
                assert(!(rawVersionId instanceof Error), rawVersionId);
                const timestamp = entry.LastModified.getTime();
                assert.strictEqual(timestamp, versioning.VersionID.getTimestamp(rawVersionId));
                assert.ok(timestamp <= previousTimestamp, `LastModified increased at version ${entry.VersionId}`);
                previousTimestamp = timestamp;
            }
        }

        it('should list versions newest first with LastModified matching their version IDs', async () => {
            const versionIds = [];
            for (const Body of ['first', 'second', 'third', 'fourth']) {
                const { VersionId } = await s3.send(new PutObjectCommand({ Bucket, Key, Body }));
                versionIds.push(VersionId);
            }
            const { Versions } = await s3.send(new ListObjectVersionsCommand({ Bucket, Prefix: Key }));
            assert.deepStrictEqual(Versions.map(entry => entry.VersionId).sort(), versionIds.sort());
            assertLastModifiedMatchesVersionId(Versions);
        });

        it('should list a delete marker with LastModified matching its version ID', async () => {
            const { VersionId } = await s3.send(new PutObjectCommand({ Bucket, Key, Body: 'body' }));
            const { VersionId: deleteMarkerId } = await s3.send(new DeleteObjectCommand({ Bucket, Key }));
            const { Versions, DeleteMarkers } = await s3.send(new ListObjectVersionsCommand({ Bucket, Prefix: Key }));
            assert.deepStrictEqual(
                Versions.map(entry => entry.VersionId),
                [VersionId],
            );
            assert.deepStrictEqual(
                DeleteMarkers.map(entry => entry.VersionId),
                [deleteMarkerId],
            );
            assertLastModifiedMatchesVersionId([...DeleteMarkers, ...Versions]);
        });
    });
});

describe('listObject - Delimiter version', function testSuite() {
    this.timeout(600000);

    withV4(sigCfg => {
        let s3;

        const objects = [
            { name: 'notes/summer/august/1.txt', value: 'foo', isNull: true },
            { name: 'notes/year.txt', value: 'foo', isNull: true },
            { name: 'notes/yore.rs', value: 'foo', isNull: true },
            { name: 'notes/zaphod/Beeblebrox.txt', value: 'foo', isNull: true },
            { name: 'Pâtisserie=中文-español-English', value: 'foo' },
            { name: 'Pâtisserie=中文-español-English', value: 'bar' },
            { name: 'notes/spring/1.txt', value: 'qux' },
            { name: 'notes/spring/1.txt', value: 'foo' },
            { name: 'notes/spring/1.txt', value: 'bar' },
            { name: 'notes/spring/2.txt', value: 'foo' },
            { name: 'notes/spring/2.txt', value: null },
            { name: 'notes/spring/march/1.txt', value: 'foo' },
            { name: 'notes/spring/march/1.txt', value: 'bar', isNull: true },
            { name: 'notes/summer/1.txt', value: 'foo' },
            { name: 'notes/summer/1.txt', value: 'bar' },
            { name: 'notes/summer/2.txt', value: 'bar' },
            { name: 'notes/summer/4.txt', value: null },
            { name: 'notes/summer/4.txt', value: null },
            { name: 'notes/summer/4.txt', value: null },
            { name: 'notes/summer/444.txt', value: null },
            { name: 'notes/summer/44444.txt', value: null },
        ];

        before(async () => {
            s3 = new S3Client(getConfig('default', sigCfg));
            await s3.send(new CreateBucketCommand({ Bucket: bucket }));
        });

        after(async () => {
            await removeAllVersionsAsync({ Bucket: bucket });
            await s3.send(new DeleteBucketCommand({ Bucket: bucket }));
        });

        it('put objects inside bucket', async () => {
            let versioning = false;

            for (const obj of objects) {
                // Toggle bucket versioning state according to the original logic
                if (!versioning && obj.isNull !== true) {
                    await s3.send(
                        new PutBucketVersioningCommand({
                            Bucket: bucket,
                            VersioningConfiguration: { Status: 'Enabled' },
                        }),
                    );
                    versioning = true;
                } else if (versioning && obj.isNull === true) {
                    await s3.send(
                        new PutBucketVersioningCommand({
                            Bucket: bucket,
                            VersioningConfiguration: { Status: 'Suspended' },
                        }),
                    );
                    versioning = false;
                }

                if (obj.value === null) {
                    // Create a delete marker, capture headers as in original test
                    const delRes = await s3.send(
                        new DeleteObjectCommand({
                            Bucket: bucket,
                            Key: obj.name,
                        }),
                    );
                    assert.strictEqual(String(delRes.DeleteMarker), 'true');
                    obj.versionId = delRes.VersionId;
                } else {
                    const putRes = await s3.send(
                        new PutObjectCommand({
                            Bucket: bucket,
                            Key: obj.name,
                            Body: obj.value,
                        }),
                    );
                    obj.versionId = putRes.VersionId || 'null';
                }
            }
        });

        [
            {
                name: 'basic listing',
                params: {},
                expectedResult: objects,
                commonPrefix: [],
                isTruncated: false,
                nextKeyMarker: undefined,
                nextVersionIdMarker: undefined,
            },
            {
                name: 'with valid key marker',
                params: { KeyMarker: 'notes/spring/1.txt' },
                expectedResult: [
                    objects[0],
                    objects[1],
                    objects[2],
                    objects[3],
                    objects[9],
                    objects[10],
                    objects[11],
                    objects[12],
                    objects[13],
                    objects[14],
                    objects[15],
                    objects[16],
                    objects[17],
                    objects[18],
                    objects[19],
                    objects[20],
                ],
                commonPrefix: [],
                isTruncated: false,
                nextKeyMarker: undefined,
                nextVersionIdMarker: undefined,
            },
            {
                name: 'with bad key marker',
                params: { KeyMarker: 'zzzz', Delimiter: '/' },
                expectedResult: [],
                commonPrefix: [],
                isTruncated: false,
                nextKeyMarker: undefined,
                nextVersionIdMarker: undefined,
            },
            {
                name: 'with maxKeys',
                params: { MaxKeys: 3 },
                expectedResult: [objects[4], objects[5], objects[8]],
                commonPrefix: [],
                isTruncated: true,
                nextKeyMarker: objects[8].name,
                nextVersionIdMarker: objects[8],
            },
            {
                name: 'with big maxKeys',
                params: { MaxKeys: 15000 },
                expectedResult: objects,
                commonPrefix: [],
                isTruncated: false,
                nextKeyMarker: undefined,
                nextVersionIdMarker: undefined,
            },
            {
                name: 'with delimiter',
                params: { Delimiter: '/' },
                expectedResult: objects.slice(4, 6),
                commonPrefix: ['notes/'],
                isTruncated: false,
                nextKeyMarker: undefined,
                nextVersionIdMarker: undefined,
            },
            {
                name: 'with long delimiter',
                params: { Delimiter: 'notes/summer' },
                expectedResult: objects.filter(obj => obj.name.indexOf('notes/summer') < 0),
                commonPrefix: ['notes/summer'],
                isTruncated: false,
                nextKeyMarker: undefined,
                nextVersionIdMarker: undefined,
            },
            {
                name: 'bad key marker and good prefix',
                params: {
                    Delimiter: '/',
                    Prefix: 'notes/summer/',
                    KeyMarker: 'notes/summer0',
                },
                expectedResult: [],
                commonPrefix: [],
                isTruncated: false,
                nextKeyMarker: undefined,
                nextVersionIdMarker: undefined,
            },
            {
                name: 'delimiter and prefix (related to #147)',
                params: { Delimiter: '/', Prefix: 'notes/' },
                expectedResult: [objects[1], objects[2]],
                commonPrefix: ['notes/spring/', 'notes/summer/', 'notes/zaphod/'],
                isTruncated: false,
                nextKeyMarker: undefined,
                nextVersionIdMarker: undefined,
            },
            {
                name: 'delimiter, prefix and marker (related to #147)',
                params: {
                    Delimiter: '/',
                    Prefix: 'notes/',
                    KeyMarker: 'notes/year.txt',
                },
                expectedResult: [objects[2]],
                commonPrefix: ['notes/zaphod/'],
                isTruncated: false,
                nextKeyMarker: undefined,
                nextVersionIdMarker: undefined,
            },
            {
                name: 'all parameters 1/5',
                params: {
                    Delimiter: '/',
                    Prefix: 'notes/',
                    KeyMarker: 'notes/',
                    MaxKeys: 1,
                },
                expectedResult: [],
                commonPrefix: ['notes/spring/'],
                isTruncated: true,
                nextKeyMarker: 'notes/spring/',
                nextVersionIdMarker: undefined,
            },
            {
                name: 'all parameters 2/5',
                params: {
                    Delimiter: '/',
                    Prefix: 'notes/',
                    KeyMarker: 'notes/spring/',
                    MaxKeys: 1,
                },
                expectedResult: [],
                commonPrefix: ['notes/summer/'],
                isTruncated: true,
                nextKeyMarker: 'notes/summer/',
                nextVersionIdMarker: undefined,
            },
            {
                name: 'all parameters 3/5',
                params: {
                    Delimiter: '/',
                    Prefix: 'notes/',
                    KeyMarker: 'notes/summer/',
                    MaxKeys: 1,
                },
                expectedResult: [objects[1]],
                commonPrefix: [],
                isTruncated: true,
                nextKeyMarker: objects[1].name,
                nextVersionIdMarker: objects[1],
            },
            {
                name: 'all parameters 4/5',
                params: {
                    Delimiter: '/',
                    Prefix: 'notes/',
                    KeyMarker: 'notes/year.txt',
                    MaxKeys: 1,
                },
                expectedResult: [objects[2]],
                commonPrefix: [],
                isTruncated: true,
                nextKeyMarker: objects[2].name,
                nextVersionIdMarker: objects[2],
            },
            {
                name: 'all parameters 5/5',
                params: {
                    Delimiter: '/',
                    Prefix: 'notes/',
                    KeyMarker: 'notes/yore.rs',
                    MaxKeys: 1,
                },
                expectedResult: [],
                commonPrefix: ['notes/zaphod/'],
                isTruncated: false,
                nextKeyMarker: undefined,
                nextVersionIdMarker: undefined,
            },
        ].forEach(test => {
            it(test.name, async () => {
                const expectedResult = test.expectedResult;
                const res = await s3.send(
                    new ListObjectVersionsCommand({
                        Bucket: bucket,
                        ...test.params,
                    }),
                );

                (res.Versions || []).forEach(result => {
                    const item = expectedResult.find(
                        obj => obj.name === result.Key && obj.versionId === result.VersionId && obj.value !== null,
                    );

                    if (!item) {
                        throw new Error(`listing fail, unexpected key ${result.Key} with version ${result.VersionId}`);
                    }
                    _assertResultElements(result, 'Version');
                });

                (res.DeleteMarkers || []).forEach(result => {
                    const item = expectedResult.find(
                        obj => obj.name === result.Key && obj.versionId === result.VersionId && obj.value === null,
                    );

                    if (!item) {
                        throw new Error(`listing fail, unexpected key ${result.Key} with version ${result.VersionId}`);
                    }
                    _assertResultElements(result, 'DeleteMarker');
                });

                (res.CommonPrefixes || []).forEach(cp => {
                    if (!test.commonPrefix.find(item => item === cp.Prefix)) {
                        throw new Error(`listing fail, unexpected prefix ${cp.Prefix}`);
                    }
                });

                assert.strictEqual(res.IsTruncated, test.isTruncated);
                assert.strictEqual(res.NextKeyMarker, test.nextKeyMarker);
                if (!test.nextVersionIdMarker) {
                    // eslint-disable-next-line no-param-reassign
                    test.nextVersionIdMarker = {};
                }
                assert.strictEqual(res.NextVersionIdMarker, test.nextVersionIdMarker.versionId);
            });
        });
    });
});
