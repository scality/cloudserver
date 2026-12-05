const assert = require('assert');

const { bucketPut } = require('../../../lib/api/bucketPut');
const bucketPutACL = require('../../../lib/api/bucketPutACL');
const objectPut = require('../../../lib/api/objectPut');
const objectPutACL = require('../../../lib/api/objectPutACL');
const metadata = require('../metadataswitch');
const DummyRequest = require('../DummyRequest');
const { cleanup, DummyRequestLogger, makeAuthInfo } = require('../helpers');

const log = new DummyRequestLogger();
const authInfo = makeAuthInfo('accessKey1');
const ownerId = authInfo.getCanonicalID();
const namespace = 'default';
const bucketName = 'bucketname';
const objectKey = 'objectname';
const xsi = 'xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"';

function aclXml(grants) {
    return (
        '<AccessControlPolicy>' +
        `<Owner><ID>${ownerId}</ID></Owner>` +
        `<AccessControlList>${grants}</AccessControlList>` +
        '</AccessControlPolicy>'
    );
}

function groupGrant(uri) {
    return `<Grant><Grantee ${xsi} xsi:type="Group"><URI>${uri}</URI></Grantee><Permission>READ</Permission></Grant>`;
}

const malformedGrants = {
    'a Grant without Grantee': '<Grant><Permission>READ</Permission></Grant>',
    'a Grant without Permission': `<Grant><Grantee ${xsi} xsi:type="CanonicalUser"><ID>${ownerId}</ID></Grantee></Grant>`,
    'a CanonicalUser without ID': `<Grant><Grantee ${xsi} xsi:type="CanonicalUser"></Grantee><Permission>READ</Permission></Grant>`,
    'a Group without URI': `<Grant><Grantee ${xsi} xsi:type="Group"></Grantee><Permission>READ</Permission></Grant>`,
    'an unknown grantee type': `<Grant><Grantee ${xsi} xsi:type="Bogus"><ID>${ownerId}</ID></Grantee><Permission>READ</Permission></Grant>`,
    'the grantee type __proto__': `<Grant><Grantee ${xsi} xsi:type="__proto__"><ID>${ownerId}</ID></Grantee><Permission>READ</Permission></Grant>`,
    'an unknown permission': `<Grant><Grantee ${xsi} xsi:type="CanonicalUser"><ID>${ownerId}</ID></Grantee><Permission>BOGUS</Permission></Grant>`,
};

function aclRequest(body, key) {
    return new DummyRequest({
        bucketName,
        namespace,
        objectKey: key,
        headers: { host: `${bucketName}.s3.amazonaws.com` },
        url: key ? `/${bucketName}/${key}?acl` : '/?acl',
        query: { acl: '' },
        post: body,
    });
}

function getBucketReadAcl(cb) {
    metadata.getBucket(bucketName, log, (err, bucket) => cb(err, bucket && bucket.getAcl().READ));
}

function getObjectReadAcl(cb) {
    metadata.getObjectMD(bucketName, objectKey, {}, log, (err, md) => cb(err, md && md.acl.READ));
}

const apis = [
    {
        name: 'PutBucketAcl',
        put: (body, cb) => bucketPutACL(authInfo, aclRequest(body), log, cb),
        getReadAcl: getBucketReadAcl,
    },
    {
        name: 'PutObjectAcl',
        put: (body, cb) => objectPutACL(authInfo, aclRequest(body, objectKey), log, cb),
        getReadAcl: getObjectReadAcl,
    },
];

describe('ACL XML bodies with bad grants', () => {
    beforeEach(done => {
        cleanup();
        const bucketRequest = new DummyRequest({
            bucketName,
            namespace,
            headers: { host: `${bucketName}.s3.amazonaws.com` },
            url: '/',
        });
        const objectRequest = new DummyRequest(
            {
                bucketName,
                namespace,
                objectKey,
                headers: { host: `${bucketName}.s3.amazonaws.com` },
                url: `/${bucketName}/${objectKey}`,
            },
            Buffer.from('body', 'utf8'),
        );
        bucketPut(authInfo, bucketRequest, log, err => {
            if (err) {
                return done(err);
            }
            return objectPut(authInfo, objectRequest, undefined, log, done);
        });
    });

    after(() => cleanup());

    apis.forEach(api => {
        Object.entries(malformedGrants).forEach(([name, grant]) => {
            it(`${api.name} returns MalformedACLError for ${name} and keeps the ACL`, done => {
                api.put(aclXml(grant), err => {
                    assert(err && err.is.MalformedACLError, `expected MalformedACLError, got ${err}`);
                    api.getReadAcl((err, readAcl) => {
                        assert.ifError(err);
                        assert.deepStrictEqual(readAcl, []);
                        done();
                    });
                });
            });
        });

        it(`${api.name} answers once with InvalidArgument for two invalid group URIs`, done => {
            const body = aclXml(groupGrant('http://bad/1') + groupGrant('http://bad/2'));
            api.put(body, err => {
                assert(err && err.is.InvalidArgument, `expected InvalidArgument, got ${err}`);
                // Mocha fails the test if done is called twice.
                setImmediate(done);
            });
        });
    });
});
