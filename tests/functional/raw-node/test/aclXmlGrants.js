const assert = require('assert');

const { makeS3Request } = require('../utils/makeRequest');

const authCredentials = {
    accessKey: 'accessKey1',
    secretKey: 'verySecretKey1',
};
const ownerId = '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be';
const bucket = 'rawnode-acl-xml-grants';
const objectKey = 'src';
const allUsers = 'http://acs.amazonaws.com/groups/global/AllUsers';
const xsi = 'xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"';

// Raw requests, so the XML body reaches the server as written. A worker that
// crashes closes the socket, so the request gets no status code.
function request(params) {
    const headers = { 'content-length': Buffer.byteLength(params.requestBody || ''), ...params.headers };
    return new Promise(resolve => {
        makeS3Request({ authCredentials, bucket, ...params, headers }, (err, res) => resolve({ err, res }));
    });
}

function assertError({ err, res }, statusCode, code) {
    assert(res, `expected a ${statusCode} ${code}, got ${err && err.message}`);
    assert.strictEqual(res.statusCode, statusCode);
    assert.strictEqual(err && err.code, code);
}

function assertOk({ err, res }) {
    assert(res, `expected a 200, got ${err && err.message}`);
    assert.strictEqual(res.statusCode, 200, err && err.code);
}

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

const apis = [
    { name: 'PutBucketAcl', params: { queryObj: { acl: '' } } },
    { name: 'PutObjectAcl', params: { objectKey, queryObj: { acl: '' } } },
];

const missingElements = {
    'a Grant without Grantee': `<Grant>${permission('READ')}</Grant>`,
    'a Grant without Permission': `<Grant>${grantee('CanonicalUser', idXml)}</Grant>`,
    'a CanonicalUser without ID': `<Grant>${grantee('CanonicalUser')}${permission('READ')}</Grant>`,
    'a Group without URI': `<Grant>${grantee('Group')}${permission('READ')}</Grant>`,
};

const outsideSchema = {
    'an unknown grantee type': `<Grant>${grantee('Bogus', idXml)}${permission('READ')}</Grant>`,
    'the grantee type __proto__': `<Grant>${grantee('__proto__', idXml)}${permission('READ')}</Grant>`,
    'an unknown permission': `<Grant>${grantee('CanonicalUser', idXml)}${permission('BOGUS')}</Grant>`,
};

describe('ACL XML bodies with bad grants', () => {
    before(async () => {
        assertOk(await request({ method: 'PUT' }));
        assertOk(await request({ method: 'PUT', objectKey, requestBody: 'body' }));
    });

    after(async () => {
        await request({ method: 'DELETE', objectKey });
        await request({ method: 'DELETE' });
    });

    apis.forEach(api => {
        describe(api.name, () => {
            // Each case starts from an ACL with one AllUsers READ grant, to check
            // that a refused request leaves it unchanged.
            beforeEach(async () => {
                assertOk(await request({ ...api.params, method: 'PUT', requestBody: aclXml(groupGrant(allUsers)) }));
            });

            afterEach(async () => {
                const { res } = await request({ ...api.params, method: 'GET' });
                assert(res.body.includes(`<URI>${allUsers}</URI>`), 'the ACL changed');
            });

            Object.entries({ ...missingElements, ...outsideSchema }).forEach(([name, grant]) => {
                it(`should return MalformedACLError for ${name}`, async () => {
                    const result = await request({ ...api.params, method: 'PUT', requestBody: aclXml(grant) });
                    assertError(result, 400, 'MalformedACLError');
                });
            });

            it('should return InvalidArgument once for two invalid group URIs', async () => {
                const body = aclXml(groupGrant('http://bogus/1') + groupGrant('http://bogus/2'));
                assertError(await request({ ...api.params, method: 'PUT', requestBody: body }), 400, 'InvalidArgument');
                assertOk(await request({ method: 'GET' }));
            });
        });
    });
});
