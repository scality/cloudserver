const assert = require('assert');
const { errors } = require('@scality/arsenal');
const {
    S3Client,
    CreateBucketCommand,
    DeleteBucketCommand,
    GetBucketPolicyCommand,
    ListBucketsCommand,
    PutBucketPolicyCommand,
} = require('@aws-sdk/client-s3');

const getConfig = require('../support/config');
const BucketUtility = require('../../lib/utility/bucket-util');

const bucket = 'policyputtestbucket';
const basicStatement = {
    Sid: 'statementid',
    Effect: 'Allow',
    Principal: '*',
    Action: ['s3:putBucketPolicy'],
    Resource: `arn:aws:s3:::${bucket}`,
};

function getPolicyParams(paramToChange) {
    const newParam = {};
    const bucketPolicy = {
        Version: '2012-10-17',
        Statement: [basicStatement],
    };
    if (paramToChange) {
        newParam[paramToChange.key] = paramToChange.value;
        bucketPolicy.Statement[0] = Object.assign({}, basicStatement, newParam);
    }
    return {
        Bucket: bucket,
        Policy: JSON.stringify(bucketPolicy),
    };
}

function getPolicyParamsWithId(paramToChange, policyId) {
    const newParam = {};
    const bucketPolicy = {
        Version: '2012-10-17',
        Id: policyId,
        Statement: [basicStatement],
    };
    if (paramToChange) {
        newParam[paramToChange.key] = paramToChange.value;
        bucketPolicy.Statement[0] = Object.assign({}, basicStatement, newParam);
    }
    return {
        Bucket: bucket,
        Policy: JSON.stringify(bucketPolicy),
    };
}

function generateRandomString(length) {
    // All allowed characters matching the regex in arsenal
    const allowedCharacters = 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+=,.@ -/';
    const allowedCharactersLength = allowedCharacters.length;

    return [...Array(length)].map(() => allowedCharacters[~~(Math.random() * allowedCharactersLength)]).join('');
}

// Each statement is [actions, resources, effect]. The effect is Allow when it
// is not given. A resource is written after the bucket ARN: '' is
// arn:aws:s3:::<bucket>, '/*' is arn:aws:s3:::<bucket>/*.
// The expected results are what AWS returns.
const bucketVersioning = ['s3:PutBucketVersioning'];
const listBucket = ['s3:ListBucket'];
const getObject = ['s3:GetObject'];
const listBucketAndGetObject = ['s3:ListBucket', 's3:GetObject'];
const actionResourceCases = [
    { name: 'a bucket action on the bucket', statements: [[bucketVersioning, ['']]], valid: true },
    { name: 'a bucket action on the objects', statements: [[bucketVersioning, ['/*']]], valid: false },
    {
        name: 'a bucket action on the bucket and the objects',
        statements: [[bucketVersioning, ['', '/*']]],
        valid: true,
    },
    { name: 's3:ListBucket on the bucket and the objects', statements: [[listBucket, ['', '/*']]], valid: true },
    {
        name: 's3:PutBucketObjectLockConfiguration on the bucket and the objects',
        statements: [[['s3:PutBucketObjectLockConfiguration'], ['', '/*']]],
        valid: true,
    },
    {
        name: 's3:GetBucketObjectLockConfiguration on the bucket and the objects',
        statements: [[['s3:GetBucketObjectLockConfiguration'], ['', '/*']]],
        valid: true,
    },
    {
        name: 's3:GetBucketObjectLockConfiguration on the bucket',
        statements: [[['s3:GetBucketObjectLockConfiguration'], ['']]],
        valid: true,
    },
    { name: 'an object action on the objects', statements: [[getObject, ['/*']]], valid: true },
    { name: 'an object action on one object', statements: [[getObject, ['/key']]], valid: true },
    { name: 'an object action on the bucket', statements: [[getObject, ['']]], valid: false },
    { name: 'an object action on the bucket and the objects', statements: [[getObject, ['', '/*']]], valid: true },
    {
        name: 's3:BypassGovernanceRetention on the objects',
        statements: [[['s3:BypassGovernanceRetention'], ['/*']]],
        valid: true,
    },
    {
        name: 's3:BypassGovernanceRetention on the bucket',
        statements: [[['s3:BypassGovernanceRetention'], ['']]],
        valid: false,
    },
    {
        name: 's3:ListMultipartUploadParts on the objects',
        statements: [[['s3:ListMultipartUploadParts'], ['/*']]],
        valid: true,
    },
    { name: 's3:AbortMultipartUpload on the bucket', statements: [[['s3:AbortMultipartUpload'], ['']]], valid: false },
    {
        name: 'a bucket action and an object action on the bucket',
        statements: [[listBucketAndGetObject, ['']]],
        valid: false,
    },
    {
        name: 'a bucket action and an object action on the objects',
        statements: [[listBucketAndGetObject, ['/*']]],
        valid: false,
    },
    {
        name: 'a bucket action and an object action on the bucket and the objects',
        statements: [[listBucketAndGetObject, ['', '/*']]],
        valid: true,
    },
    { name: 's3:* on the bucket', statements: [[['s3:*'], ['']]], valid: true },
    { name: 's3:* on the objects', statements: [[['s3:*'], ['/*']]], valid: true },
    { name: '* on the objects', statements: [[['*'], ['/*']]], valid: true },
    { name: 's3:Get* on the bucket', statements: [[['s3:Get*'], ['']]], valid: true },
    { name: 's3:Get* on the objects', statements: [[['s3:Get*'], ['/*']]], valid: true },
    { name: 's3:List* on the objects', statements: [[['s3:List*'], ['/*']]], valid: true },
    { name: 's3:GetObject* on the bucket', statements: [[['s3:GetObject*'], ['']]], valid: false },
    { name: 's3:PutBucket* on the objects', statements: [[['s3:PutBucket*'], ['/*']]], valid: false },
    { name: 's3:*Object* on the bucket', statements: [[['s3:*Object*'], ['']]], valid: true },
    { name: 'a lowercase object action on the objects', statements: [[['s3:getobject'], ['/*']]], valid: true },
    { name: 'a lowercase object action on the bucket', statements: [[['s3:getobject'], ['']]], valid: false },
    { name: 'a string action on the bucket and the objects', statements: [['s3:ListBucket', ['', '/*']]], valid: true },
    { name: 's3:*Accelerate* on the objects', statements: [[['s3:*Accelerate*'], ['/*']]], valid: false },
    { name: 's3:Put*Lock* on the objects', statements: [[['s3:Put*Lock*'], ['/*']]], valid: false },
    // The other object lock policies that an end-to-end suite grants or denies on the
    // bucket and the objects are covered by the cases named 's3:PutBucketObjectLockConfiguration
    // on the bucket and the objects', 's3:GetBucketObjectLockConfiguration on the bucket and the
    // objects' (both Allow) and 'a Deny of s3:PutBucketObjectLockConfiguration on the bucket and
    // the objects'. The Deny of the get action is the one missing.
    {
        name: 'a Deny of s3:GetBucketObjectLockConfiguration on the bucket and the objects',
        statements: [[['s3:GetBucketObjectLockConfiguration'], ['', '/*'], 'Deny']],
        valid: true,
    },
    {
        name: 'a Deny of s3:PutBucketObjectLockConfiguration on the bucket and the objects',
        statements: [[['s3:PutBucketObjectLockConfiguration'], ['', '/*'], 'Deny']],
        valid: true,
    },
    {
        name: 'a valid Allow statement and an invalid Deny statement',
        statements: [
            [getObject, ['/*']],
            [getObject, [''], 'Deny'],
        ],
        valid: false,
    },
    {
        name: 'two statements when only one is valid',
        statements: [
            [getObject, ['/*']],
            [getObject, ['']],
        ],
        valid: false,
    },
];

// Check for the expected error response code and status code.
function assertError(err, expectedErr) {
    if (expectedErr === null) {
        assert.strictEqual(err, null, `expected no error but got '${err}'`);
    } else {
        assert.strictEqual(
            err.name,
            expectedErr,
            `incorrect error response code: should be '${expectedErr}' but got '${err.name}'`,
        );
        assert.strictEqual(
            err.$metadata.httpStatusCode,
            errors[expectedErr].code,
            'incorrect error status code: should be  ' +
                `${errors[expectedErr].code}, but got '${err.$metadata.httpStatusCode}'`,
        );
    }
}

describe('aws-sdk test put bucket policy', () => {
    let s3;
    let otherAccountS3;

    before(() => {
        const config = getConfig('default', { signatureVersion: 'v4' });
        s3 = new S3Client(config);
        otherAccountS3 = new BucketUtility('lisa', {}).s3;
    });

    it('should return NoSuchBucket error if bucket does not exist', async () => {
        const params = getPolicyParams();
        try {
            await s3.send(new PutBucketPolicyCommand(params));
            throw new Error('Expected NoSuchBucket error');
        } catch (err) {
            assertError(err, 'NoSuchBucket');
        }
    });

    describe('config rules', () => {
        beforeEach(() => s3.send(new CreateBucketCommand({ Bucket: bucket })));

        afterEach(() => s3.send(new DeleteBucketCommand({ Bucket: bucket })));

        it('should return MethodNotAllowed if user is not bucket owner', async () => {
            const params = getPolicyParams();
            try {
                await otherAccountS3.send(new PutBucketPolicyCommand(params));
                throw new Error('Expected MethodNotAllowed error');
            } catch (err) {
                assertError(err, 'MethodNotAllowed');
            }
        });

        it('should put a bucket policy on bucket', async () => {
            const params = getPolicyParams();
            await s3.send(new PutBucketPolicyCommand(params));
        });

        it('should not allow bucket policy with no Action', async () => {
            const params = getPolicyParams({ key: 'Action', value: '' });
            try {
                await s3.send(new PutBucketPolicyCommand(params));
                throw new Error('Expected MalformedPolicy error');
            } catch (err) {
                assertError(err, 'MalformedPolicy');
            }
        });

        it('should not allow bucket policy with no Effect', async () => {
            const params = getPolicyParams({ key: 'Effect', value: '' });
            try {
                await s3.send(new PutBucketPolicyCommand(params));
                throw new Error('Expected MalformedPolicy error');
            } catch (err) {
                assertError(err, 'MalformedPolicy');
            }
        });

        it('should not allow bucket policy with no Resource', async () => {
            const params = getPolicyParams({ key: 'Resource', value: '' });
            try {
                await s3.send(new PutBucketPolicyCommand(params));
                throw new Error('Expected MalformedPolicy error');
            } catch (err) {
                assertError(err, 'MalformedPolicy');
            }
        });

        it('should not allow bucket policy with no Principal', async () => {
            const params = getPolicyParams({ key: 'Principal', value: '' });
            try {
                await s3.send(new PutBucketPolicyCommand(params));
                throw new Error('Expected MalformedPolicy error');
            } catch (err) {
                assertError(err, 'MalformedPolicy');
            }
        });

        it('should return MalformedPolicy because Id is not a string', async () => {
            const params = getPolicyParamsWithId(null, 59);
            try {
                await s3.send(new PutBucketPolicyCommand(params));
                throw new Error('Expected MalformedPolicy error');
            } catch (err) {
                assertError(err, 'MalformedPolicy');
            }
        });

        it('should put a bucket policy on bucket since Id is a string', async () => {
            const params = getPolicyParamsWithId(null, 'cd3ad3d9-2776-4ef1-a904-4c229d1642e');
            await s3.send(new PutBucketPolicyCommand(params));
        });

        it('should allow bucket policy with pincipal arn less than 2048 characters', async () => {
            const params = getPolicyParams({
                key: 'Principal',
                value: { AWS: `arn:aws:iam::767707094035:user/${generateRandomString(150)}` },
            });
            await s3.send(new PutBucketPolicyCommand(params));
        });

        it('should not allow bucket policy with pincipal arn more than 2048 characters', async () => {
            const params = getPolicyParams({
                key: 'Principal',
                value: { AWS: `arn:aws:iam::767707094035:user/${generateRandomString(2020)}` },
            });
            try {
                await s3.send(new PutBucketPolicyCommand(params));
                throw new Error('Expected MalformedPolicy error');
            } catch (err) {
                assertError(err, 'MalformedPolicy');
            }
        });

        it('should allow bucket policy with valid SourceIp condition', async () => {
            const params = getPolicyParams({
                key: 'Condition',
                value: {
                    IpAddress: {
                        'aws:SourceIp': '192.168.100.0/24',
                    },
                },
            });
            await s3.send(new PutBucketPolicyCommand(params));
        });

        it('should not allow bucket policy with invalid SourceIp format', async () => {
            const params = getPolicyParams({
                key: 'Condition',
                value: {
                    IpAddress: {
                        'aws:SourceIp': '192.168.100', // Invalid IP format
                    },
                },
            });
            try {
                await s3.send(new PutBucketPolicyCommand(params));
                throw new Error('Expected MalformedPolicy error');
            } catch (err) {
                assertError(err, 'MalformedPolicy');
            }
        });

        it('should allow bucket policy with valid s3:object-lock-remaining-retention-days condition', async () => {
            const params = getPolicyParams({
                key: 'Condition',
                value: {
                    NumericGreaterThanEquals: {
                        's3:object-lock-remaining-retention-days': '30',
                    },
                },
            });
            await s3.send(new PutBucketPolicyCommand(params));
        });

        // yep, this is the expected behaviour
        it('should not reject policy with invalid s3:object-lock-remaining-retention-days value', async () => {
            const params = getPolicyParams({
                key: 'Condition',
                value: {
                    NumericGreaterThanEquals: {
                        's3:object-lock-remaining-retention-days': '-1', // Invalid value
                    },
                },
            });
            await s3.send(new PutBucketPolicyCommand(params));
        });

        // this too ¯\_(ツ)_/¯
        it('should not reject policy with a key starting with aws:', async () => {
            const params = getPolicyParams({
                key: 'Condition',
                value: {
                    NumericGreaterThanEquals: {
                        'aws:have-a-nice-day': 'blabla', // Invalid value
                    },
                },
            });
            await s3.send(new PutBucketPolicyCommand(params));
        });

        it('should reject policy with a key that does not exist that does not start with aws:', async () => {
            const params = getPolicyParams({
                key: 'Condition',
                value: {
                    NumericGreaterThanEquals: {
                        'have-a-nice-day': 'blabla', // Invalid value
                    },
                },
            });
            try {
                await s3.send(new PutBucketPolicyCommand(params));
                throw new Error('Expected MalformedPolicy error');
            } catch (err) {
                assertError(err, 'MalformedPolicy');
            }
        });

        it('should enforce policies with both SourceIp and s3:object-lock conditions together', async () => {
            const params = getPolicyParams({
                key: 'Condition',
                value: {
                    IpAddress: {
                        'aws:SourceIp': '192.168.100.0/24',
                    },
                    NumericGreaterThanEquals: {
                        's3:object-lock-remaining-retention-days': '30',
                    },
                },
            });
            await s3.send(new PutBucketPolicyCommand(params));
        });

        it('should return error if a condition one of the condition values is invalid', async () => {
            const params = getPolicyParams({
                key: 'Condition',
                value: {
                    IpAddress: {
                        'aws:SourceIp': '192.168.100',
                    },
                    NumericGreaterThanEquals: {
                        's3:object-lock-remaining-retention-days': '30',
                    },
                },
            });
            try {
                await s3.send(new PutBucketPolicyCommand(params));
                throw new Error('Expected MalformedPolicy error');
            } catch (err) {
                assertError(err, 'MalformedPolicy');
            }
        });
    });

    describe('action and resource rules', () => {
        const resourceBucket = `policyresourcetest-${Date.now()}`;
        let ownerCanonicalId;

        before(async () => {
            const { Owner } = await s3.send(new ListBucketsCommand({}));
            ownerCanonicalId = Owner.ID;
        });

        beforeEach(() => s3.send(new CreateBucketCommand({ Bucket: resourceBucket })));

        afterEach(() => s3.send(new DeleteBucketCommand({ Bucket: resourceBucket })));

        function putPolicyParams(statements) {
            const policy = JSON.stringify({
                Version: '2012-10-17',
                Statement: statements.map(([actions, resources, effect = 'Allow'], index) => ({
                    Sid: `statement${index}`,
                    Effect: effect,
                    Principal: { CanonicalUser: ownerCanonicalId },
                    Action: actions,
                    Resource: resources.map(resource => `arn:aws:s3:::${resourceBucket}${resource}`),
                })),
            });
            return { Bucket: resourceBucket, Policy: policy };
        }

        actionResourceCases.forEach(({ name, statements, valid }) => {
            if (valid) {
                it(`should accept ${name}`, async () => {
                    await s3.send(new PutBucketPolicyCommand(putPolicyParams(statements)));
                    const { Policy } = await s3.send(new GetBucketPolicyCommand({ Bucket: resourceBucket }));
                    assert.strictEqual(JSON.parse(Policy).Statement.length, statements.length);
                });
                return;
            }
            it(`should refuse ${name} with 400 MalformedPolicy`, async () => {
                try {
                    await s3.send(new PutBucketPolicyCommand(putPolicyParams(statements)));
                    throw new Error('Expected MalformedPolicy error');
                } catch (err) {
                    assertError(err, 'MalformedPolicy');
                    assert.strictEqual(err.message, 'Action does not apply to any resource(s) in statement');
                }
                // The refused policy is not stored.
                try {
                    await s3.send(new GetBucketPolicyCommand({ Bucket: resourceBucket }));
                    throw new Error('Expected NoSuchBucketPolicy error');
                } catch (err) {
                    assert.strictEqual(err.name, 'NoSuchBucketPolicy');
                }
            });
        });
    });

    // The wildcard bucket names are refused by CloudServer's own resource
    // check, as AWS does: the answer and error text are what AWS returned.
    describe('wildcard bucket names in a resource', () => {
        const wildcardBucket = `policywildcardtest-${Date.now()}`;

        beforeEach(() => s3.send(new CreateBucketCommand({ Bucket: wildcardBucket })));

        afterEach(() => s3.send(new DeleteBucketCommand({ Bucket: wildcardBucket })));

        [
            ['s3:GetObject', 'a bucket name wildcard on an object action'],
            ['s3:ListBucket', 'a bucket name wildcard on a bucket action'],
        ].forEach(([action, name]) => {
            it(`should refuse ${name} with MalformedPolicy: Policy has invalid resource`, async () => {
                const policy = JSON.stringify({
                    Version: '2012-10-17',
                    Statement: [
                        {
                            Effect: 'Allow',
                            Principal: '*',
                            Action: action,
                            Resource: `arn:aws:s3:::${wildcardBucket.slice(0, 1)}*`,
                        },
                    ],
                });
                try {
                    await s3.send(new PutBucketPolicyCommand({ Bucket: wildcardBucket, Policy: policy }));
                    throw new Error('Expected MalformedPolicy error');
                } catch (err) {
                    assertError(err, 'MalformedPolicy');
                    assert.strictEqual(err.message, 'Policy has invalid resource');
                }
            });
        });
    });

    describe('an action that does not exist', () => {
        const unknownActionBucket = `policyunknownaction-${Date.now()}`;

        beforeEach(() => s3.send(new CreateBucketCommand({ Bucket: unknownActionBucket })));

        afterEach(() => s3.send(new DeleteBucketCommand({ Bucket: unknownActionBucket })));

        // s3:GetBucket is not an S3 action (s3:ListBucket and s3:GetBucketLocation are).
        it('should refuse s3:GetBucket with MalformedPolicy: Policy has invalid action', async () => {
            const policy = JSON.stringify({
                Version: '2012-10-17',
                Statement: [
                    {
                        Sid: 'statementid1234',
                        Effect: 'Allow',
                        Principal: '*',
                        Action: ['s3:GetBucket'],
                        Resource: [`arn:aws:s3:::${unknownActionBucket}`],
                    },
                ],
            });
            try {
                await s3.send(new PutBucketPolicyCommand({ Bucket: unknownActionBucket, Policy: policy }));
                throw new Error('Expected MalformedPolicy error');
            } catch (err) {
                assertError(err, 'MalformedPolicy');
                assert.strictEqual(err.message, 'Policy has invalid action');
            }
        });
    });
});
