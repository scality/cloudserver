const assert = require('assert');
const collectResponseHeaders = require('../../../lib/utilities/collectResponseHeaders');
const { config } = require('../../../lib/Config');
const kms = require('../../../lib/kms/wrapper');

const coldLocation = 'location-dmf-v1';

describe('Middleware: Collect Response Headers', () => {
    it('should be able to set replication status when config is set', () => {
        const objectMD = { replicationInfo: { status: 'REPLICA' } };
        const headers = collectResponseHeaders(objectMD);
        assert.deepStrictEqual(headers['x-amz-replication-status'], 'REPLICA');
    });

    it('should mark a replica with x-amz-meta-scal-replica', () => {
        const objectMD = {
            replicationInfo: { status: 'REPLICA', isReplica: true },
        };
        const headers = collectResponseHeaders(objectMD);
        assert.deepStrictEqual(headers['x-amz-replication-status'], 'REPLICA');
        assert.deepStrictEqual(headers['x-amz-meta-scal-replica'], 'true');
    });

    it('should mark a replica written without the isReplica flag', () => {
        const objectMD = { replicationInfo: { status: 'REPLICA' } };
        const headers = collectResponseHeaders(objectMD);
        assert.deepStrictEqual(headers['x-amz-replication-status'], 'REPLICA');
        assert.deepStrictEqual(headers['x-amz-meta-scal-replica'], 'true');
    });

    it('should default to REPLICA when isReplica is true and status is absent', () => {
        const objectMD = { replicationInfo: { isReplica: true } };
        const headers = collectResponseHeaders(objectMD);
        assert.deepStrictEqual(headers['x-amz-replication-status'], 'REPLICA');
        assert.deepStrictEqual(headers['x-amz-meta-scal-replica'], 'true');
    });

    ['PENDING', 'PROCESSING', 'FAILED'].forEach(status => {
        it(`should expose onward status ${status} on a cascaded replica`, () => {
            const objectMD = { replicationInfo: { status, isReplica: true } };
            const headers = collectResponseHeaders(objectMD);
            assert.deepStrictEqual(headers['x-amz-replication-status'], status);
            assert.deepStrictEqual(headers['x-amz-meta-scal-replica'], 'true');
        });
    });

    it('should report REPLICA once onward replication is COMPLETED', () => {
        const objectMD = {
            replicationInfo: { status: 'COMPLETED', isReplica: true },
        };
        const headers = collectResponseHeaders(objectMD);
        assert.deepStrictEqual(headers['x-amz-replication-status'], 'REPLICA');
        assert.deepStrictEqual(headers['x-amz-meta-scal-replica'], 'true');
    });

    it('should not mark x-amz-meta-scal-replica when not a replica', () => {
        const objectMD = {
            replicationInfo: { status: 'PENDING', isReplica: false },
        };
        const headers = collectResponseHeaders(objectMD);
        assert.deepStrictEqual(headers['x-amz-meta-scal-replica'], undefined);
    });

    it('should use replicationInfo.status when isReplica is false', () => {
        const objectMD = {
            replicationInfo: { status: 'PENDING', isReplica: false },
        };
        const headers = collectResponseHeaders(objectMD);
        assert.deepStrictEqual(headers['x-amz-replication-status'], 'PENDING');
    });

    it('should set the replication status of each site', () => {
        const objectMD = {
            replicationInfo: {
                status: 'COMPLETED',
                backends: [
                    { site: 'us-east-1', status: 'COMPLETED', dataStoreVersionId: '123' },
                    { site: 'us-west-2', status: 'COMPLETED', dataStoreVersionId: '' },
                ],
            },
        };
        const headers = collectResponseHeaders(objectMD);
        assert.deepStrictEqual(headers['x-amz-replication-status'], 'COMPLETED');
        assert.deepStrictEqual(headers['x-amz-meta-us-east-1-replication-status'], 'COMPLETED');
        assert.deepStrictEqual(headers['x-amz-meta-us-east-1-version-id'], '123');
        assert.deepStrictEqual(headers['x-amz-meta-us-west-2-replication-status'], 'COMPLETED');
        assert.deepStrictEqual(headers['x-amz-meta-us-west-2-version-id'], undefined);
    });

    [
        { md: { replicationInfo: null }, test: 'when config is not set' },
        { md: {}, test: 'for older objects' },
    ].forEach(item => {
        it(`should skip replication header ${item.test}`, () => {
            const headers = collectResponseHeaders(item.md);
            assert.deepStrictEqual(headers['x-amz-replication-status'], undefined);
        });
    });

    it('should add the Accept-Ranges header', () => {
        const headers = collectResponseHeaders({});
        assert.strictEqual(headers['Accept-Ranges'], 'bytes');
    });

    it('should return an undefined value when x-amz-website-redirect-location is empty', () => {
        const objectMD = { 'x-amz-website-redirect-location': '' };
        const headers = collectResponseHeaders(objectMD);
        assert.strictEqual(headers['x-amz-website-redirect-location'], undefined);
    });

    it('should return the (nonempty) value of WebsiteRedirectLocation', () => {
        const obj = { 'x-amz-website-redirect-location': 'google.com' };
        const headers = collectResponseHeaders(obj);
        assert.strictEqual(headers['x-amz-website-redirect-location'], 'google.com');
    });

    it('should not report the STANDARD storage class', () => {
        const headers = collectResponseHeaders({ 'x-amz-storage-class': 'STANDARD' });
        assert.strictEqual(headers['x-amz-storage-class'], undefined);
    });

    it('should report a cold location as the storage class', () => {
        const headers = collectResponseHeaders({ 'x-amz-storage-class': coldLocation });
        assert.strictEqual(headers['x-amz-storage-class'], coldLocation);
    });

    describe('with a cold location named after an AWS archive storage class', () => {
        before(() => {
            config.locationConstraints.glacier = { ...config.locationConstraints[coldLocation] };
        });

        after(() => {
            delete config.locationConstraints.glacier;
        });

        it('should report an archive location with the AWS storage class name', () => {
            const headers = collectResponseHeaders({ 'x-amz-storage-class': 'glacier' });
            assert.strictEqual(headers['x-amz-storage-class'], 'GLACIER');
        });
    });

    it('should not report an archive location with the AWS name without a cold location of that name', () => {
        const headers = collectResponseHeaders({ 'x-amz-storage-class': 'glacier' });
        assert.strictEqual(headers['x-amz-storage-class'], 'glacier');
    });

    it('should not set flag when transition not in progress', () => {
        const obj = {};
        const headers = collectResponseHeaders(obj);
        assert.strictEqual(headers['x-amz-scal-transition-in-progress'], undefined);
        assert.strictEqual(headers['x-amz-meta-scal-s3-transition-in-progress'], undefined);
    });

    it('should set flag when transition in progress', () => {
        const obj = { 'x-amz-scal-transition-in-progress': 'true' };
        const headers = collectResponseHeaders(obj);
        assert.strictEqual(headers['x-amz-scal-transition-in-progress'], undefined);
        assert.strictEqual(headers['x-amz-meta-scal-s3-transition-in-progress'], true);
    });

    describe('with kmsHideScalityArn', () => {
        const kmsKeyIdHeader = 'x-amz-server-side-encryption-aws-kms-key-id';
        let kmsHideScalityArn;

        before(() => {
            kmsHideScalityArn = config.kmsHideScalityArn;
            config.kmsHideScalityArn = true;
        });

        after(() => {
            config.kmsHideScalityArn = kmsHideScalityArn;
        });

        it('should return the key ID of a key in the default KMS without arn prefix', () => {
            const headers = collectResponseHeaders({
                'x-amz-server-side-encryption': 'aws:kms',
                [kmsKeyIdHeader]: `${kms.arnPrefix}abcd`,
            });
            assert.strictEqual(headers[kmsKeyIdHeader], 'abcd');
        });

        it('should return the arn of a key in another KMS', () => {
            const keyArn = 'arn:scality:kms:external:kmip:thales2:key/54';
            const headers = collectResponseHeaders({
                'x-amz-server-side-encryption': 'aws:kms',
                [kmsKeyIdHeader]: keyArn,
            });
            assert.strictEqual(headers[kmsKeyIdHeader], keyArn);
        });
    });

    [
        { stored: 'gzip', expected: 'gzip' },
        { stored: 'gzip, br', expected: 'gzip, br' },
        { stored: 'gzip,', expected: 'gzip' },
        { stored: 'base64, ', expected: 'base64' },
        { stored: ' gzip', expected: 'gzip' },
        { stored: ',', expected: undefined },
        { stored: '', expected: undefined },
        { stored: undefined, expected: undefined },
    ].forEach(({ stored, expected }) => {
        it(`should return Content-Encoding ${JSON.stringify(expected)} for stored ${JSON.stringify(stored)}`, () => {
            const headers = collectResponseHeaders({ 'content-encoding': stored });
            assert.strictEqual(headers['Content-Encoding'], expected);
        });
    });

    [
        { stored: 'cache-control', returned: 'Cache-Control', value: 'max-age=86400' },
        { stored: 'content-disposition', returned: 'Content-Disposition', value: 'attachment' },
        { stored: 'content-language', returned: 'Content-Language', value: 'en-US' },
        { stored: 'content-type', returned: 'Content-Type', value: 'text/plain' },
        { stored: 'expires', returned: 'Expires', value: 'Thu, 01 Dec 2033 16:00:00 GMT' },
    ].forEach(({ stored, returned, value }) => {
        it(`should return the stored ${stored} as ${returned}`, () => {
            const headers = collectResponseHeaders({ [stored]: value });
            assert.strictEqual(headers[returned], value);
        });

        [undefined, ''].forEach(empty => {
            it(`should not return ${returned} when ${stored} is ${JSON.stringify(empty)}`, () => {
                const headers = collectResponseHeaders({ [stored]: empty });
                assert.strictEqual(headers[returned], undefined);
            });
        });
    });
});
