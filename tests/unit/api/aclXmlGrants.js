const assert = require('assert');

const { bucketPut } = require('../../../lib/api/bucketPut');
const bucketPutACL = require('../../../lib/api/bucketPutACL');
const objectPut = require('../../../lib/api/objectPut');
const objectPutACL = require('../../../lib/api/objectPutACL');
const constants = require('../../../constants');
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

function grantee(type, content = '') {
    return `<Grantee ${xsi} xsi:type="${type}">${content}</Grantee>`;
}

function permission(name) {
    return `<Permission>${name}</Permission>`;
}

function groupGrant(uri) {
    return `<Grant>${grantee('Group', `<URI>${uri}</URI>`)}${permission('READ')}</Grant>`;
}

const idXml = `<ID>${ownerId}</ID>`;

const malformedGrants = {
    'a Grant without Grantee': `<Grant>${permission('READ')}</Grant>`,
    'a Grant without Permission': `<Grant>${grantee('CanonicalUser', idXml)}</Grant>`,
    'a CanonicalUser without ID': `<Grant>${grantee('CanonicalUser')}${permission('READ')}</Grant>`,
    'a Group without URI': `<Grant>${grantee('Group')}${permission('READ')}</Grant>`,
    'an unknown grantee type': `<Grant>${grantee('Bogus', idXml)}${permission('READ')}</Grant>`,
    'the grantee type __proto__': `<Grant>${grantee('__proto__', idXml)}${permission('READ')}</Grant>`,
    'an unknown permission': `<Grant>${grantee('CanonicalUser', idXml)}${permission('BOGUS')}</Grant>`,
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
        describe(api.name, () => {
            // Each case starts from an ACL with one AllUsers READ grant, to check
            // that a refused request leaves it unchanged.
            beforeEach(done => api.put(aclXml(groupGrant(constants.publicId)), done));

            Object.entries(malformedGrants).forEach(([name, grant]) => {
                it(`returns MalformedACLError for ${name} and keeps the ACL`, done => {
                    api.put(aclXml(grant), err => {
                        assert(err && err.is.MalformedACLError, `expected MalformedACLError, got ${err}`);
                        api.getReadAcl((err, readAcl) => {
                            assert.ifError(err);
                            assert.deepStrictEqual(readAcl, [constants.publicId]);
                            done();
                        });
                    });
                });
            });

            it('answers once with InvalidArgument for two invalid group URIs', done => {
                const body = aclXml(groupGrant('http://bad/1') + groupGrant('http://bad/2'));
                api.put(body, err => {
                    assert(err && err.is.InvalidArgument, `expected InvalidArgument, got ${err}`);
                    // Mocha fails the test if done is called twice.
                    setImmediate(done);
                });
            });
        });
    });
});
