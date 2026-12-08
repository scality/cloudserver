const assert = require('assert');
const async = require('async');

const { errorInstances } = require('@scality/arsenal');
const { bucketPut } = require('../../../lib/api/bucketPut');
const bucketPutVersioning = require('../../../lib/api/bucketPutVersioning');
const bucketPutReplication = require('../../../lib/api/bucketPutReplication');

const { cleanup, DummyRequestLogger, makeAuthInfo, replicationTestUtils } = require('../helpers');
const metadata = require('../../../lib/metadata/wrapper');

const xmlEnableVersioning =
    '<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
    '<Status>Enabled</Status>' +
    '</VersioningConfiguration>';

const xmlSuspendVersioning =
    '<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
    '<Status>Suspended</Status>' +
    '</VersioningConfiguration>';

const locConstraintVersioned =
    '<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
    '<LocationConstraint>withversioning</LocationConstraint>' +
    '</CreateBucketConfiguration>';

const locConstraintNonVersioned =
    '<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
    '<LocationConstraint>withoutversioning</LocationConstraint>' +
    '</CreateBucketConfiguration>';

const externalVersioningErrorMessage =
    'We do not currently support putting a versioned object to a location-constraint of type Azure or GCP.';

const log = new DummyRequestLogger();
const bucketName = 'bucketname';
const authInfo = makeAuthInfo('accessKey1');

function _getPutBucketRequest(xml) {
    const request = {
        bucketName,
        headers: { host: `${bucketName}.s3.amazonaws.com` },
        url: '/',
    };
    request.post = xml;
    return request;
}

function _setPullReplicationMarkers(sources, sinks, cb) {
    metadata.getBucket(bucketName, log, (err, bucket) => {
        if (err) {
            return cb(err);
        }
        if (sources) {
            bucket.setPullReplicationSources(sources);
        }
        if (sinks) {
            bucket.setPullReplicationSinks(sinks);
        }
        return metadata.updateBucket(bucketName, bucket, log, cb);
    });
}

function _putVersioningRequest(xml) {
    const request = {
        bucketName,
        headers: { host: `${bucketName}.s3.amazonaws.com` },
        url: '/?versioning',
        query: { versioning: '' },
    };
    request.post = xml;
    return request;
}

describe('bucketPutVersioning API', () => {
    before(() => cleanup());
    afterEach(() => cleanup());

    describe('with version enabled location constraint', () => {
        beforeEach(done => {
            const request = _getPutBucketRequest(locConstraintVersioned);
            bucketPut(authInfo, request, log, done);
        });

        const tests = [
            {
                msg: 'should successfully enable versioning on location constraint with supportsVersioning set to true',
                input: xmlEnableVersioning,
                output: { Status: 'Enabled' },
            },
            {
                msg: 'should suspend versioning on location constraint with supportsVersioning set to true',
                input: xmlSuspendVersioning,
                output: { Status: 'Suspended' },
            },
        ];
        tests.forEach(test =>
            it(test.msg, done => {
                const request = _putVersioningRequest(test.input);
                bucketPutVersioning(authInfo, request, log, err => {
                    assert.ifError(err, `Expected success, but got err: ${err}`);
                    metadata.getBucket(bucketName, log, (err, bucket) => {
                        assert.ifError(err, `Expected success, but got err: ${err}`);
                        assert.deepStrictEqual(bucket._versioningConfiguration, test.output);
                        done();
                    });
                });
            }),
        );

        it('should not suspend versioning on bucket with replication', done => {
            async.series(
                [
                    // Enable versioning to allow putting a replication config.
                    next => {
                        const request = _putVersioningRequest(xmlEnableVersioning);
                        bucketPutVersioning(authInfo, request, log, next);
                    },
                    // Put the replication config on the bucket.
                    next => {
                        const request = replicationTestUtils.createBucketPutReplicationReq(bucketName);
                        bucketPutReplication(authInfo, request, log, next);
                    },
                    // Attempt to suspend versioning.
                    next => {
                        const request = _putVersioningRequest(xmlSuspendVersioning);
                        bucketPutVersioning(authInfo, request, log, err => {
                            assert(err.is.InvalidBucketState);
                            next();
                        });
                    },
                ],
                done,
            );
        });

        const pullReplicationTests = [
            {
                msg: 'should not suspend versioning on a pull replication source',
                sources: { 'dr-1': {} },
                input: xmlSuspendVersioning,
                error: true,
            },
            {
                msg: 'should not enable versioning on a pull replication source',
                sources: { 'dr-1': {} },
                input: xmlEnableVersioning,
                error: true,
            },
            {
                msg: 'should not suspend versioning on a pull replication sink',
                sinks: { 'dr-1': {} },
                input: xmlSuspendVersioning,
                error: true,
            },
            {
                msg: 'should not enable versioning on a pull replication sink',
                sinks: { 'dr-1': {} },
                input: xmlEnableVersioning,
                error: true,
            },
        ];
        pullReplicationTests.forEach(test =>
            it(test.msg, done => {
                async.series(
                    [
                        next => bucketPutVersioning(authInfo, _putVersioningRequest(xmlEnableVersioning), log, next),
                        next => _setPullReplicationMarkers(test.sources, test.sinks, next),
                        next =>
                            bucketPutVersioning(authInfo, _putVersioningRequest(test.input), log, err => {
                                if (test.error) {
                                    assert.strictEqual(err?.message, 'InvalidBucketState');
                                } else {
                                    assert.ifError(err);
                                }
                                next();
                            }),
                        next =>
                            metadata.getBucket(bucketName, log, (err, bucket) => {
                                assert.ifError(err);
                                assert.strictEqual(bucket.getVersioningConfiguration().Status, 'Enabled');
                                next();
                            }),
                    ],
                    done,
                );
            }),
        );
    });

    describe('with version disabled location constraint', () => {
        beforeEach(done => {
            const request = _getPutBucketRequest(locConstraintNonVersioned);
            bucketPut(authInfo, request, log, done);
        });

        const tests = [
            {
                msg:
                    'should return error if enabling versioning on location ' +
                    'constraint with supportsVersioning set to false',
                input: xmlEnableVersioning,
                output: { error: errorInstances.NotImplemented.customizeDescription(externalVersioningErrorMessage) },
            },
            {
                msg:
                    'should return error if suspending versioning on ' +
                    ' location constraint with supportsVersioning set to false',
                input: xmlSuspendVersioning,
                output: { error: errorInstances.NotImplemented.customizeDescription(externalVersioningErrorMessage) },
            },
        ];
        tests.forEach(test =>
            it(test.msg, done => {
                const putBucketVersioningRequest = _putVersioningRequest(test.input);
                bucketPutVersioning(authInfo, putBucketVersioningRequest, log, err => {
                    assert.deepStrictEqual(err, test.output.error);
                    done();
                });
            }),
        );
    });
});
