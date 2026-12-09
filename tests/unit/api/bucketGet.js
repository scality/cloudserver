const assert = require('assert');
const querystring = require('querystring');
const { promisify } = require('util');

const async = require('async');
const { parseString, parseStringPromise } = require('xml2js');

const { bucketGet, processMasterVersions, processVersions } = require('../../../lib/api/bucketGet');
const { bucketPut } = require('../../../lib/api/bucketPut');
const { config } = require('../../../lib/Config');
const bucketPutVersioning = require('../../../lib/api/bucketPutVersioning');
const { objectDelete } = require('../../../lib/api/objectDelete');
const objectPut = require('../../../lib/api/objectPut');
const metadata = require('../../../lib/metadata/wrapper');
const { cleanup, DummyRequestLogger, makeAuthInfo, versioningTestUtils } = require('../helpers');
const DummyRequest = require('../DummyRequest');

const authInfo = makeAuthInfo('accessKey1');
const bucketName = 'bucketname';
const delimiter = '/';
const log = new DummyRequestLogger();
const namespace = 'default';
const postBody = Buffer.from('I am a body', 'utf8');
const prefix = 'sub';

const objectName1 = `${prefix}${delimiter}objectName1`;
const objectName2 = `${prefix}${delimiter}objectName2`;
const objectName3 = 'invalidURI~~~b';
const objectName4 = `${objectName1}&><"'`;
const testPutBucketRequest = new DummyRequest(
    {
        bucketName,
        headers: {},
        url: `/${bucketName}`,
        namespace,
    },
    Buffer.alloc(0),
);
const testPutObjectRequest1 = new DummyRequest(
    {
        bucketName,
        headers: {},
        url: `/${bucketName}/${objectName1}`,
        namespace,
        objectKey: objectName1,
    },
    postBody,
);
const testPutObjectRequest2 = new DummyRequest(
    {
        bucketName,
        headers: {},
        url: `/${bucketName}/${objectName2}`,
        namespace,
        objectKey: objectName2,
    },
    postBody,
);
const testPutObjectRequest3 = new DummyRequest(
    {
        bucketName,
        headers: {},
        url: `/${bucketName}/${objectName3}`,
        namespace,
        objectKey: objectName3,
    },
    postBody,
);
const testPutObjectRequest4 = new DummyRequest(
    {
        bucketName,
        headers: {},
        url: `/${bucketName}/${objectName3}`,
        namespace,
        objectKey: objectName4,
    },
    postBody,
);

const baseGetRequest = {
    bucketName,
    namespace,
    headers: { host: '/' },
    actionImplicitDenies: false,
};
const baseUrl = `/${bucketName}`;

const tests = [
    {
        name: 'list of all objects if no delimiter specified',
        request: Object.assign({ query: {}, url: baseUrl }, baseGetRequest),
        assertion: result => {
            assert.strictEqual(result.ListBucketResult.Contents[1].Key[0], objectName1);
            assert.strictEqual(result.ListBucketResult.Contents[2].Key[0], objectName2);
            assert.strictEqual(result.ListBucketResult.Contents[0].Key[0], objectName3);
        },
    },
    {
        name: 'return name of common prefix of common prefix objects if delimiter and prefix specified',
        request: Object.assign(
            {
                url: `/${bucketName}?delimiter=${delimiter}&prefix=${prefix}`,
                query: { delimiter, prefix },
            },
            baseGetRequest,
        ),
        assertion: result =>
            assert.strictEqual(result.ListBucketResult.CommonPrefixes[0].Prefix[0], `${prefix}${delimiter}`),
    },
    {
        name: 'return empty list when max-keys is set to 0',
        request: Object.assign({ query: { 'max-keys': '0' }, url: baseUrl }, baseGetRequest),
        assertion: result => assert.strictEqual(result.ListBucketResult.Contents, undefined),
    },
    {
        name: 'return no more keys than max-keys specified',
        request: Object.assign({ query: { 'max-keys': '1' }, url: baseUrl }, baseGetRequest),
        assertion: result => {
            assert.strictEqual(result.ListBucketResult.Contents[0].Key[0], objectName3);
            assert.strictEqual(result.ListBucketResult.Contents[1], undefined);
        },
    },
    {
        name: 'next token is not url encoded',
        request: Object.assign(
            {
                query: { 'max-keys': '1' },
                url: baseUrl,
            },
            baseGetRequest,
        ),
        assertion: result => {
            assert.strictEqual(result.ListBucketResult.Contents[0].Key[0], objectName3);
            assert.strictEqual(result.ListBucketResult.Contents[1], undefined);
            assert.strictEqual(result.ListBucketResult.NextContinuationToken[0], 'aW52YWxpZFVSSX5+fmI=');
        },
    },
    {
        name: 'next token is not url encoded even with encoding url enabled',
        request: Object.assign(
            {
                query: { 'encoding-type': 'url', 'max-keys': '1' },
                url: baseUrl,
            },
            baseGetRequest,
        ),
        assertion: result => {
            assert.strictEqual(result.ListBucketResult.Contents[0].Key[0], objectName3);
            assert.strictEqual(result.ListBucketResult.Contents[1], undefined);
            assert.strictEqual(result.ListBucketResult.NextContinuationToken[0], 'aW52YWxpZFVSSX5+fmI=');
        },
    },
    {
        name: 'return max-keys number from request even if greater than actual keys returned',
        request: Object.assign({ query: { 'max-keys': '99999' }, url: baseUrl }, baseGetRequest),
        assertion: result => assert.strictEqual(result.ListBucketResult.MaxKeys[0], '99999'),
    },
    {
        name: 'return max-keys number from request even when value is 0',
        request: Object.assign({ query: { 'max-keys': '0' }, url: baseUrl }, baseGetRequest),
        assertion: result => assert.strictEqual(result.ListBucketResult.MaxKeys[0], '0'),
    },
    {
        name: 'url encode object key name if requested',
        request: Object.assign({ query: { 'encoding-type': 'url' }, url: baseUrl }, baseGetRequest),
        assertion: result => {
            assert.strictEqual(result.ListBucketResult.Contents[0].Key[0], querystring.escape(objectName3));
            assert.strictEqual(result.ListBucketResult.Contents[1].Key[0], querystring.escape(objectName1));
        },
    },
];

describe('bucketGet API', () => {
    beforeEach(() => {
        cleanup();
    });

    tests.forEach(test => {
        it(`should ${test.name}`, done => {
            const testGetRequest = test.request;

            async.waterfall(
                [
                    next => bucketPut(authInfo, testPutBucketRequest, log, next),
                    (_, next) => objectPut(authInfo, testPutObjectRequest1, undefined, log, next),
                    (_, next) => objectPut(authInfo, testPutObjectRequest2, undefined, log, next),
                    (_, next) => objectPut(authInfo, testPutObjectRequest3, undefined, log, next),
                    (_, next) => bucketGet(authInfo, testGetRequest, log, next),
                    (result, _, next) => parseString(result, next),
                ],
                (_, result) => {
                    test.assertion(result);
                    done();
                },
            );
        });
    });

    it('should return an InvalidArgument error if max-keys == -1', done => {
        const testGetRequest = Object.assign({ query: { 'max-keys': '-1' } }, baseGetRequest);
        bucketGet(authInfo, testGetRequest, log, err => {
            assert.strictEqual(err.is.InvalidArgument, true);
            done();
        });
    });

    it('should escape invalid xml characters in object key names', done => {
        const testGetRequest = Object.assign({ query: {}, url: baseUrl }, baseGetRequest);

        async.waterfall(
            [
                next => bucketPut(authInfo, testPutBucketRequest, log, next),
                (_, next) => objectPut(authInfo, testPutObjectRequest4, undefined, log, next),
                (_, next) => bucketGet(authInfo, testGetRequest, log, next),
                (result, _, next) => parseString(result, next),
            ],
            (_, result) => {
                assert.strictEqual(result.ListBucketResult.Contents[0].Key[0], testPutObjectRequest4.objectKey);
                done();
            },
        );
    });

    it('should return xml that refers to the s3 docs for xml specs', done => {
        const testGetRequest = Object.assign({ query: {}, url: baseUrl }, baseGetRequest);

        async.waterfall(
            [
                next => bucketPut(authInfo, testPutBucketRequest, log, next),
                (_, next) => bucketGet(authInfo, testGetRequest, log, next),
                (result, _, next) => parseString(result, next),
            ],
            (_, result) => {
                assert.strictEqual(result.ListBucketResult.$.xmlns, 'http://s3.amazonaws.com/doc/2006-03-01/');
                done();
            },
        );
    });
});

const testsForV2 = [
    ...tests,
    {
        name: 'return no owner info when --fetch-owner option is not used',
        request: Object.assign({ query: {}, url: baseUrl }, baseGetRequest),
        assertion: result => {
            const owners = result.ListBucketResult.Contents.filter(c => c.Owner);
            assert.strictEqual(owners.length, 0);
        },
    },
    {
        name: 'return owner info when --fetch-owner option is used',
        request: Object.assign({ query: { 'fetch-owner': 'true' }, url: baseUrl }, baseGetRequest),
        assertion: result => {
            const owners = result.ListBucketResult.Contents.filter(
                c =>
                    c.Owner[0].ID[0] === authInfo.canonicalID &&
                    c.Owner[0].DisplayName[0] === authInfo.accountDisplayName,
            );
            assert.strictEqual(owners.length, result.ListBucketResult.Contents.length);
        },
    },
    {
        name: 'return no owner info when --no-fetch-owner option is used',
        request: Object.assign({ query: { 'fetch-owner': 'false' }, url: baseUrl }, baseGetRequest),
        assertion: result => {
            const owners = result.ListBucketResult.Contents.filter(c => c.Owner);
            assert.strictEqual(owners.length, 0);
        },
    },
    {
        name: 'return max-keys number from request even when value is 0',
        request: Object.assign({ query: { 'max-keys': '0' }, url: baseUrl }, baseGetRequest),
        assertion: result => assert.strictEqual(result.ListBucketResult.MaxKeys[0], '0'),
    },
];

describe('bucketGet API V2', () => {
    beforeEach(() => {
        cleanup();
    });

    testsForV2.forEach(test => {
        /* eslint-disable no-param-reassign */
        test.request.query['list-type'] = 2;
        test.request.url =
            test.request.url.indexOf('?') > -1 ? `${test.request.url}&list-type=2` : `${test.request.url}?list-type=2`;
        /* eslint-enable no-param-reassign */

        it(`should ${test.name}`, done => {
            const testGetRequest = test.request;

            async.waterfall(
                [
                    next => bucketPut(authInfo, testPutBucketRequest, log, next),
                    (_, next) => objectPut(authInfo, testPutObjectRequest1, undefined, log, next),
                    (_, next) => objectPut(authInfo, testPutObjectRequest2, undefined, log, next),
                    (_, next) => objectPut(authInfo, testPutObjectRequest3, undefined, log, next),
                    (_, next) => bucketGet(authInfo, testGetRequest, log, next),
                    (result, _, next) => parseString(result, next),
                ],
                (_, result) => {
                    // v2 requests should return 'KeyCount' in response
                    const keyCount = Number.parseInt(result.ListBucketResult.KeyCount[0], 10);
                    const keysReturned = result.ListBucketResult.Contents ? result.ListBucketResult.Contents.length : 0;
                    assert.strictEqual(keyCount, keysReturned);
                    // assert the results from tests
                    test.assertion(result);
                    if (result.ListBucketResult.IsTruncated && result.ListBucketResult.IsTruncated[0] === 'false') {
                        assert.strictEqual(result.ListBucketResult.NextContinuationToken, undefined);
                    }
                    done();
                },
            );
        });
    });

    describe('x-amz-optional-object-attributes header', () => {
        const oneDay = 24 * 60 * 60 * 1000;
        const archiveInfo = { archiveId: 'archive-1', archiveVersion: 1 };
        const restoreExpiry = new Date(Date.now() + oneDay);
        const restoredArchive = {
            archiveInfo,
            restoreRequestedAt: new Date(Date.now() - oneDay),
            restoreRequestedDays: 2,
            restoreCompletedAt: new Date(Date.now() - oneDay / 2),
            restoreWillExpireAt: restoreExpiry,
        };

        // sets the archive field of an object, as the cold storage services do
        const setArchive = (key, archive, cb) =>
            metadata.getObjectMD(bucketName, key, {}, log, (err, objMD) => {
                if (err) {
                    return cb(err);
                }
                return metadata.putObjectMD(
                    bucketName,
                    key,
                    { ...objMD, archive },
                    { versionId: objMD.versionId },
                    log,
                    putErr => cb(putErr),
                );
            });

        it('should return an error if the header is empty', done => {
            const testGetRequest = Object.assign(
                {
                    query: {},
                    url: baseUrl,
                },
                baseGetRequest,
            );
            testGetRequest.headers['x-amz-optional-object-attributes'] = '';

            async.waterfall(
                [
                    next => bucketPut(authInfo, testPutBucketRequest, log, next),
                    (_, next) => bucketGet(authInfo, testGetRequest, log, next),
                    (result, _, next) => parseString(result, next),
                ],
                err => {
                    assert.strictEqual(err.is.InvalidArgument, true);
                    done();
                },
            );
        });

        it('should return an error for invalid optional attributes', done => {
            const testGetRequest = Object.assign(
                {
                    query: {},
                    url: baseUrl,
                },
                baseGetRequest,
            );
            testGetRequest.headers['x-amz-optional-object-attributes'] = 'InvalidAttribute';

            async.series(
                [
                    next => bucketPut(authInfo, testPutBucketRequest, log, next),
                    next => bucketGet(authInfo, testGetRequest, log, next),
                ],
                err => {
                    assert.strictEqual(err.is.InvalidArgument, true);
                    done();
                },
            );
        });

        it('should accept wildcard value', done => {
            const testGetRequest = Object.assign(
                {
                    query: {},
                    url: baseUrl,
                },
                baseGetRequest,
            );
            testGetRequest.headers['x-amz-optional-object-attributes'] = 'x-amz-meta-*';

            async.waterfall(
                [
                    next => bucketPut(authInfo, testPutBucketRequest, log, next),
                    (_, next) => bucketGet(authInfo, testGetRequest, log, next),
                    (result, _, next) => parseString(result, next),
                ],
                (err, result) => {
                    assert.strictEqual(err, null);
                    assert.strictEqual(result.ListBucketResult.$.xmlns, 'http://s3.amazonaws.com/doc/2006-03-01/');
                    done();
                },
            );
        });

        it('should return an error for a mix of valid and invalid attributes', done => {
            const testGetRequest = Object.assign(
                {
                    query: {},
                    url: baseUrl,
                },
                baseGetRequest,
            );
            testGetRequest.headers['x-amz-optional-object-attributes'] = 'RestoreStatus,InvalidAttribute';

            async.series(
                [
                    next => bucketPut(authInfo, testPutBucketRequest, log, next),
                    next => bucketGet(authInfo, testGetRequest, log, next),
                ],
                err => {
                    assert.strictEqual(err.is.InvalidArgument, true);
                    done();
                },
            );
        });

        it('should handle attributes with leading/trailing whitespace', done => {
            const testGetRequest = Object.assign(
                {
                    query: {},
                    url: baseUrl,
                },
                baseGetRequest,
            );
            testGetRequest.headers['x-amz-optional-object-attributes'] = '   x-amz-meta-foo    ';

            async.waterfall(
                [
                    next => bucketPut(authInfo, testPutBucketRequest, log, next),
                    (_, next) => bucketGet(authInfo, testGetRequest, log, next),
                    (result, _, next) => parseString(result, next),
                ],
                (err, result) => {
                    assert.strictEqual(err, null);
                    assert.strictEqual(result.ListBucketResult.$.xmlns, 'http://s3.amazonaws.com/doc/2006-03-01/');
                    done();
                },
            );
        });

        it('should handle multiple valid attributes', done => {
            const testGetRequest = Object.assign(
                {
                    query: {},
                    url: baseUrl,
                },
                baseGetRequest,
            );
            testGetRequest.headers['x-amz-optional-object-attributes'] = 'RestoreStatus,x-amz-meta-foo,x-amz-meta-bar';

            async.waterfall(
                [
                    next => bucketPut(authInfo, testPutBucketRequest, log, next),
                    (_, next) => bucketGet(authInfo, testGetRequest, log, next),
                    (result, _, next) => parseString(result, next),
                ],
                (err, result) => {
                    assert.strictEqual(err, null);
                    assert.strictEqual(result.ListBucketResult.$.xmlns, 'http://s3.amazonaws.com/doc/2006-03-01/');
                    done();
                },
            );
        });

        it('should return user metadata if requested and present', done => {
            const objectNameMeta = 'objectWithMeta';
            const putRequest = new DummyRequest(
                {
                    bucketName,
                    headers: { 'x-amz-meta-color': 'red' },
                    url: `/${bucketName}/${objectNameMeta}`,
                    namespace,
                    objectKey: objectNameMeta,
                },
                postBody,
            );

            const testGetRequest = Object.assign(
                {
                    query: {},
                    url: baseUrl,
                },
                baseGetRequest,
            );
            testGetRequest.headers['x-amz-optional-object-attributes'] = 'x-amz-meta-color';

            async.waterfall(
                [
                    next => bucketPut(authInfo, testPutBucketRequest, log, next),
                    (_, next) => objectPut(authInfo, putRequest, undefined, log, next),
                    (_, next) => bucketGet(authInfo, testGetRequest, log, next),
                    (result, _, next) => parseString(result, next),
                ],
                (err, result) => {
                    assert.strictEqual(err, null);
                    const content = result.ListBucketResult.Contents[0];
                    assert.strictEqual(content.Key[0], objectNameMeta);
                    assert.strictEqual(content['x-amz-meta-color'][0], 'red');
                    done();
                },
            );
        });

        it('should not duplicate elements when the header repeats tokens', done => {
            const objectNameMeta = 'objectWithRepeatedTokens';
            const putRequest = new DummyRequest(
                {
                    bucketName,
                    headers: { 'x-amz-meta-color': 'red' },
                    url: `/${bucketName}/${objectNameMeta}`,
                    namespace,
                    objectKey: objectNameMeta,
                },
                postBody,
            );

            const testGetRequest = Object.assign(
                {
                    query: {},
                    url: baseUrl,
                },
                baseGetRequest,
            );
            testGetRequest.headers['x-amz-optional-object-attributes'] =
                'RestoreStatus,RestoreStatus,x-amz-meta-color,x-amz-meta-color';

            async.waterfall(
                [
                    next => bucketPut(authInfo, testPutBucketRequest, log, next),
                    (_, next) => objectPut(authInfo, putRequest, undefined, log, next),
                    (_, next) => setArchive(objectNameMeta, restoredArchive, next),
                    next => bucketGet(authInfo, testGetRequest, log, next),
                    (result, _, next) => parseString(result, next),
                ],
                (err, result) => {
                    assert.strictEqual(err, null);
                    const content = result.ListBucketResult.Contents[0];
                    assert.strictEqual(content.Key[0], objectNameMeta);
                    assert.strictEqual(content.RestoreStatus.length, 1);
                    assert.strictEqual(content['x-amz-meta-color'].length, 1);
                    assert.strictEqual(content['x-amz-meta-color'][0], 'red');
                    done();
                },
            );
        });

        it('should return all user metadata if wildcard requested', done => {
            const objectNameMeta = 'objectWithMetaWildcard';
            const putRequest = new DummyRequest(
                {
                    bucketName,
                    headers: { 'x-amz-meta-color': 'red', 'x-amz-meta-size': 'large' },
                    url: `/${bucketName}/${objectNameMeta}`,
                    namespace,
                    objectKey: objectNameMeta,
                },
                postBody,
            );

            const testGetRequest = Object.assign(
                {
                    query: {},
                    url: baseUrl,
                },
                baseGetRequest,
            );
            testGetRequest.headers['x-amz-optional-object-attributes'] = 'x-amz-meta-*';

            async.waterfall(
                [
                    next => bucketPut(authInfo, testPutBucketRequest, log, next),
                    (_, next) => objectPut(authInfo, putRequest, undefined, log, next),
                    (_, next) => bucketGet(authInfo, testGetRequest, log, next),
                    (result, _, next) => parseString(result, next),
                ],
                (err, result) => {
                    assert.strictEqual(err, null);
                    const content = result.ListBucketResult.Contents[0];
                    assert.strictEqual(content.Key[0], objectNameMeta);
                    assert.strictEqual(content['x-amz-meta-color'][0], 'red');
                    assert.strictEqual(content['x-amz-meta-size'][0], 'large');
                    done();
                },
            );
        });

        it('should return user metadata in version listing if requested', done => {
            const objectNameMeta = 'objectWithMetaVersion';
            const putRequest = new DummyRequest(
                {
                    bucketName,
                    headers: { 'x-amz-meta-ver': '1' },
                    url: `/${bucketName}/${objectNameMeta}`,
                    namespace,
                    objectKey: objectNameMeta,
                },
                postBody,
            );

            const testGetRequest = Object.assign(
                {
                    query: { versions: '' },
                    url: `${baseUrl}?versions`,
                },
                baseGetRequest,
            );
            testGetRequest.headers['x-amz-optional-object-attributes'] = 'x-amz-meta-ver';

            async.waterfall(
                [
                    next => bucketPut(authInfo, testPutBucketRequest, log, next),
                    (_, next) => objectPut(authInfo, putRequest, undefined, log, next),
                    (_, next) => bucketGet(authInfo, testGetRequest, log, next),
                    (result, _, next) => parseString(result, next),
                ],
                (err, result) => {
                    assert.strictEqual(err, null);
                    const version = result.ListVersionsResult.Version[0];
                    assert.strictEqual(version.Key[0], objectNameMeta);
                    assert.strictEqual(version['x-amz-meta-ver'][0], '1');
                    done();
                },
            );
        });

        it('should not include optional attributes on delete markers in versions listing', done => {
            const objectNameMeta = 'objectWithMetaAndDeleteMarker';
            const putRequest = new DummyRequest(
                {
                    bucketName,
                    headers: { 'x-amz-meta-color': 'red' },
                    url: `/${bucketName}/${objectNameMeta}`,
                    namespace,
                    objectKey: objectNameMeta,
                },
                postBody,
            );
            const deleteRequest = new DummyRequest({
                bucketName,
                headers: {},
                url: `/${bucketName}/${objectNameMeta}`,
                namespace,
                objectKey: objectNameMeta,
                actionImplicitDenies: false,
            });
            const versioningRequest = {
                bucketName,
                headers: { host: `${bucketName}.s3.amazonaws.com` },
                url: '/?versioning',
                query: { versioning: '' },
                actionImplicitDenies: false,
                post:
                    '<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
                    '<Status>Enabled</Status></VersioningConfiguration>',
            };

            const testGetRequest = Object.assign(
                {
                    query: { versions: '' },
                    url: `${baseUrl}?versions`,
                },
                baseGetRequest,
            );
            testGetRequest.headers['x-amz-optional-object-attributes'] = 'RestoreStatus,x-amz-meta-color';

            async.waterfall(
                [
                    next => bucketPut(authInfo, testPutBucketRequest, log, next),
                    (_, next) => bucketPutVersioning(authInfo, versioningRequest, log, next),
                    (_, next) => objectPut(authInfo, putRequest, undefined, log, next),
                    (_, next) => setArchive(objectNameMeta, restoredArchive, next),
                    next => objectDelete(authInfo, deleteRequest, log, next),
                    (_, next) => bucketGet(authInfo, testGetRequest, log, next),
                    (result, _, next) => parseString(result, next),
                ],
                (err, result) => {
                    assert.strictEqual(err, null);
                    const { Version, DeleteMarker } = result.ListVersionsResult;
                    assert.strictEqual(Version.length, 1);
                    assert.strictEqual(Version[0].Key[0], objectNameMeta);
                    assert.strictEqual(Version[0]['x-amz-meta-color'][0], 'red');
                    assert.strictEqual(Version[0].RestoreStatus.length, 1);

                    assert.strictEqual(DeleteMarker.length, 1);
                    assert.strictEqual(DeleteMarker[0].Key[0], objectNameMeta);
                    assert.strictEqual(DeleteMarker[0]['x-amz-meta-color'], undefined);
                    assert.strictEqual(DeleteMarker[0].RestoreStatus, undefined);
                    done();
                },
            );
        });

        it('should return user metadata as case insentive (lowercase header)', done => {
            const objectNameMeta = 'objectWithMeta';
            const putRequest = new DummyRequest(
                {
                    bucketName,
                    headers: { 'x-amz-meta-color': 'yellow' },
                    url: `/${bucketName}/${objectNameMeta}`,
                    namespace,
                    objectKey: objectNameMeta,
                },
                postBody,
            );

            const testGetRequest = Object.assign(
                {
                    query: {},
                    url: baseUrl,
                },
                baseGetRequest,
            );
            testGetRequest.headers['x-amz-optional-object-attributes'] = 'x-amz-meta-coLor';

            async.waterfall(
                [
                    next => bucketPut(authInfo, testPutBucketRequest, log, next),
                    (_, next) => objectPut(authInfo, putRequest, undefined, log, next),
                    (_, next) => bucketGet(authInfo, testGetRequest, log, next),
                    (result, _, next) => parseString(result, next),
                ],
                (err, result) => {
                    assert.strictEqual(err, null);
                    const content = result.ListBucketResult.Contents[0];
                    assert.strictEqual(content.Key[0], objectNameMeta);
                    assert.strictEqual(content['x-amz-meta-color'][0], 'yellow');
                    done();
                },
            );
        });

        describe('RestoreStatus', () => {
            // archive field of one object per restore state, keyed by object name
            const archiveByState = {
                'never-archived': undefined,
                'archived-never-restored': { archiveInfo },
                'restore-in-progress': {
                    archiveInfo,
                    restoreRequestedAt: new Date(),
                    restoreRequestedDays: 2,
                },
                'restore-completed': restoredArchive,
            };
            const expectedRestoreStatusByState = {
                'never-archived': undefined,
                'archived-never-restored': undefined,
                'restore-in-progress': [{ IsRestoreInProgress: ['true'] }],
                'restore-completed': [
                    { IsRestoreInProgress: ['false'], RestoreExpiryDate: [restoreExpiry.toISOString()] },
                ],
            };

            const putObjectInEveryState = async () => {
                for (const [key, archive] of Object.entries(archiveByState)) {
                    const request = versioningTestUtils.createPutObjectRequest(bucketName, key, postBody);
                    await promisify(objectPut)(authInfo, request, undefined, log);
                    if (archive) {
                        await promisify(setArchive)(key, archive);
                    }
                }
            };

            const listWithRestoreStatus = async query => {
                const request = {
                    ...baseGetRequest,
                    headers: { ...baseGetRequest.headers, 'x-amz-optional-object-attributes': 'RestoreStatus' },
                    query,
                    url: `${baseUrl}?${querystring.stringify(query)}`,
                };
                const [xml] = await bucketGet(authInfo, request, log);
                return parseStringPromise(xml);
            };

            const assertRestoreStatusByState = entries => {
                assert.deepStrictEqual(entries.map(entry => entry.Key[0]).sort(), Object.keys(archiveByState).sort());
                for (const entry of entries) {
                    assert.deepStrictEqual(
                        entry.RestoreStatus,
                        expectedRestoreStatusByState[entry.Key[0]],
                        `RestoreStatus of ${entry.Key[0]}`,
                    );
                }
            };

            [
                { api: 'ListObjects', query: {} },
                { api: 'ListObjectsV2', query: { 'list-type': '2' } },
            ].forEach(({ api, query }) => {
                it(`should return RestoreStatus only for objects with a restore state in ${api}`, async () => {
                    await promisify(bucketPut)(authInfo, testPutBucketRequest, log);
                    await putObjectInEveryState();
                    const result = await listWithRestoreStatus(query);
                    assertRestoreStatusByState(result.ListBucketResult.Contents);
                });
            });

            it('should return RestoreStatus only for objects with a restore state in ListObjectVersions', async () => {
                await promisify(bucketPut)(authInfo, testPutBucketRequest, log);
                await promisify(bucketPutVersioning)(
                    authInfo,
                    versioningTestUtils.createBucketPutVersioningReq(bucketName, 'Enabled'),
                    log,
                );
                await putObjectInEveryState();
                const result = await listWithRestoreStatus({ versions: '' });
                assertRestoreStatusByState(result.ListVersionsResult.Version);
            });
        });
    });
});

describe('bucketGet API with x-amz-scal-archive-info header', () => {
    // cold location named after an AWS archive class, reported as GLACIER by default
    const coldLocation = 'glacier';
    const coldObject = 'cold-object';

    const listingApis = [
        { api: 'ListObjects', query: {}, getEntries: res => res.ListBucketResult.Contents },
        { api: 'ListObjectsV2', query: { 'list-type': '2' }, getEntries: res => res.ListBucketResult.Contents },
        { api: 'ListObjectVersions', query: { versions: '' }, getEntries: res => res.ListVersionsResult.Version },
    ];

    const list = async (query, headers) => {
        const request = {
            ...baseGetRequest,
            headers: { ...baseGetRequest.headers, ...headers },
            query,
            url: `${baseUrl}?${querystring.stringify(query)}`,
        };
        const [xml] = await bucketGet(authInfo, request, log);
        return parseStringPromise(xml);
    };

    before(() => {
        config.locationConstraints[coldLocation] = { ...config.locationConstraints['location-dmf-v1'] };
    });

    after(() => {
        delete config.locationConstraints[coldLocation];
    });

    beforeEach(async () => {
        cleanup();
        await promisify(bucketPut)(authInfo, testPutBucketRequest, log);
        const request = versioningTestUtils.createPutObjectRequest(bucketName, coldObject, postBody);
        await promisify(objectPut)(authInfo, request, undefined, log);
        const objMD = await promisify(metadata.getObjectMD.bind(metadata))(bucketName, coldObject, {}, log);
        await promisify(metadata.putObjectMD.bind(metadata))(
            bucketName,
            coldObject,
            { ...objMD, 'x-amz-storage-class': coldLocation, 'dataStoreName': coldLocation },
            {},
            log,
        );
    });

    listingApis.forEach(({ api, query, getEntries }) => {
        it(`should report the cold location as is in ${api}`, async () => {
            const result = await list(query, { 'x-amz-scal-archive-info': 'true' });
            assert.deepStrictEqual(getEntries(result)[0].StorageClass, [coldLocation]);
        });

        it(`should report the AWS archive class of the cold location in ${api} without the header`, async () => {
            const result = await list(query, {});
            assert.deepStrictEqual(getEntries(result)[0].StorageClass, ['GLACIER']);
        });
    });

    [
        { api: 'ListObjects', process: processMasterVersions, getEntries: res => res.ListBucketResult.Contents },
        { api: 'ListObjectVersions', process: processVersions, getEntries: res => res.ListVersionsResult.Version },
    ].forEach(({ api, process, getEntries }) => {
        it(`should report the data location of a STANDARD object in ${api}`, async () => {
            const entry = {
                key: 'hot-object',
                value: {
                    LastModified: new Date().toISOString(),
                    ETag: 'be747eb4b75517bf6b3cf7c5fbb62f3a',
                    Size: 11,
                    Owner: { ID: authInfo.canonicalID, DisplayName: authInfo.accountDisplayName },
                    StorageClass: 'STANDARD',
                    dataStoreName: 'us-east-1',
                },
            };
            const listing = { Contents: [entry], Versions: [entry], CommonPrefixes: [], IsTruncated: false };
            const listParams = { maxKeys: 1000, optionalAttributes: new Set() };

            const withHeader = await parseStringPromise(
                process(bucketName, { ...listParams, archiveInfo: true }, listing),
            );
            assert.deepStrictEqual(getEntries(withHeader)[0].StorageClass, ['us-east-1']);

            const withoutHeader = await parseStringPromise(process(bucketName, listParams, listing));
            assert.deepStrictEqual(getEntries(withoutHeader)[0].StorageClass, ['STANDARD']);
        });
    });
});
