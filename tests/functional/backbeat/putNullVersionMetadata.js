'use strict';

const assert = require('assert');
const { promisify } = require('util');
const { v4: uuidv4 } = require('uuid');
const {
    CreateBucketCommand,
    DeleteObjectCommand,
    HeadObjectCommand,
    ListObjectVersionsCommand,
    PutBucketVersioningCommand,
    PutObjectCommand,
} = require('@aws-sdk/client-s3');

const BucketUtility = require('../aws-node-sdk/lib/utility/bucket-util');
const { makeRequest } = require('../raw-node/utils/makeRequest');
const { config } = require('../../../lib/Config');

const makeRequestPromised = promisify(makeRequest);

const KEY = 'null-version';
// the only location flagged "isCRR" in tests/locationConfig/locationConfigTests.json
const SOURCE_LOCATION = 'location-crr-v1';

const bucketUtil = new BucketUtility('default', {});
const s3 = bucketUtil.s3;

const itIfCompatMode = config.nullVersionCompatMode ? it : it.skip;
const itIfCleanRead = process.env.S3METADATA === 'mongodb' ? it : it.skip;

describe('putMetadata of a null version', function testSuite() {
    this.timeout(60000);

    let authCredentials;
    let source;
    let destination;

    function setVersioning(bucket, Status) {
        return s3.send(new PutBucketVersioningCommand({ Bucket: bucket, VersioningConfiguration: { Status } }));
    }

    async function putObject() {
        const { VersionId } = await s3.send(new PutObjectCommand({ Bucket: source, Key: KEY }));
        return VersionId;
    }

    async function putSuspendedObject() {
        await setVersioning(source, 'Suspended');
        await putObject();
        await setVersioning(source, 'Enabled');
    }

    function requestMetadata(method, bucket, versionId, requestBody) {
        return makeRequestPromised({
            authCredentials,
            hostname: process.env.IP || '127.0.0.1',
            port: 8000,
            method,
            path: `/_/backbeat/metadata/${bucket}/${KEY}`,
            queryObj: { versionId },
            requestBody,
            jsonResponse: true,
        });
    }

    async function getMetadata(versionId) {
        const { body } = await requestMetadata('GET', source, versionId);
        return JSON.parse(body).Body;
    }

    async function replicate(...versionIds) {
        for (const versionId of versionIds) {
            await requestMetadata('PUT', destination, versionId, await getMetadata(versionId));
        }
    }

    async function listVersions(bucket) {
        const { Versions = [] } = await s3.send(new ListObjectVersionsCommand({ Bucket: bucket }));
        return Versions.map(({ VersionId, IsLatest }) => ({ VersionId, IsLatest }));
    }

    async function assertReplicated() {
        assert.deepStrictEqual(await listVersions(destination), await listVersions(source));
        await s3.send(new HeadObjectCommand({ Bucket: destination, Key: KEY, VersionId: 'null' }));
    }

    async function deleteVersion(versionId) {
        await Promise.all(
            [source, destination].map(Bucket =>
                s3.send(new DeleteObjectCommand({ Bucket, Key: KEY, VersionId: versionId })),
            ),
        );
    }

    before(async () => {
        const { accessKeyId, secretAccessKey } = await s3.config.credentials();
        authCredentials = { accessKey: accessKeyId, secretKey: secretAccessKey };
    });

    beforeEach(async () => {
        const id = uuidv4().split('-')[0];
        source = `put-null-source-${id}`;
        destination = `put-null-destination-${id}`;
        await s3.send(new CreateBucketCommand({ Bucket: source }));
        await s3.send(new CreateBucketCommand({ Bucket: destination }));
        await setVersioning(destination, 'Enabled');
    });

    afterEach(async () => {
        await bucketUtil.emptyMany([source, destination]);
        await bucketUtil.deleteMany([source, destination]);
    });

    it('should keep it behind a newer version replicated after it', async () => {
        await putObject();
        await replicate('null');
        await setVersioning(source, 'Enabled');
        await replicate(await putObject());
        await assertReplicated();
    });

    it('should put it behind the newer versions replicated before it', async () => {
        await putObject();
        await setVersioning(source, 'Enabled');
        const v1 = await putObject();
        const v2 = await putObject();
        await replicate(v2, v1, 'null');
        await assertReplicated();

        await replicate('null');
        await assertReplicated();

        await deleteVersion(v2);
        await assertReplicated();
    });

    it('should keep it current when an older version is replicated after it', async () => {
        await setVersioning(source, 'Enabled');
        const v1 = await putObject();
        await putSuspendedObject();
        await replicate('null', v1);
        await assertReplicated();
    });

    it('should keep it between an older and a newer version', async () => {
        await setVersioning(source, 'Enabled');
        await replicate(await putObject());
        await putSuspendedObject();
        await replicate('null');
        await assertReplicated();

        const v2 = await putObject();
        await replicate(v2);
        await assertReplicated();

        await deleteVersion(v2);
        await assertReplicated();
    });

    // with null keys, a version does not reference the null version
    itIfCompatMode('should put it behind a newer version when it was read before it had a version ID', async () => {
        await putObject();
        await setVersioning(source, 'Enabled');
        const nullMD = await getMetadata('null');
        await replicate(await putObject());
        await requestMetadata('PUT', destination, 'null', nullMD);
        await assertReplicated();
    });

    itIfCleanRead('should localize it behind a newer version', async () => {
        await putObject();
        await setVersioning(source, 'Enabled');
        const v1 = await putObject();
        await replicate(v1);

        const nullMD = await getMetadata('null');
        const hiddenMD = JSON.stringify({ ...JSON.parse(nullMD), dataStoreName: SOURCE_LOCATION });
        await requestMetadata('PUT', destination, 'null', hiddenMD);
        assert.deepStrictEqual(await listVersions(destination), [{ VersionId: v1, IsLatest: true }]);

        await requestMetadata('PUT', destination, 'null', nullMD);
        await assertReplicated();
    });
});
