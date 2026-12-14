const assert = require('assert');
const crypto = require('crypto');
const {
    IAMClient,
    GetUserCommand,
    CreateUserCommand,
    CreateAccessKeyCommand,
    CreatePolicyCommand,
    AttachUserPolicyCommand,
    DetachUserPolicyCommand,
    DeletePolicyCommand,
    DeleteAccessKeyCommand,
    DeleteUserCommand,
    ListAccessKeysCommand,
    ListAttachedUserPoliciesCommand,
    ListPoliciesCommand,
    CreateRoleCommand,
    AttachRolePolicyCommand,
    DetachRolePolicyCommand,
    DeleteRoleCommand,
    ListAttachedRolePoliciesCommand,
} = require('@aws-sdk/client-iam');
const { STSClient, AssumeRoleCommand } = require('@aws-sdk/client-sts');
const { models } = require('@scality/arsenal');

const { makeRequest, makeS3Request } = require('../../utils/makeRequest');
const { getCredentials } = require('../../../aws-node-sdk/test/support/credentials');
const getConfig = require('../../../aws-node-sdk/test/support/config');
const { config } = require('../../../../../lib/Config');

const ipAddress = process.env.IP ? process.env.IP : 'localhost';
const { accessKeyId, secretAccessKey } = getCredentials();
const authCredentials = { accessKey: accessKeyId, secretKey: secretAccessKey };

// The router gives these answers before it reads the destination API flag.
// Thus the answers are the same when the flag is on or off. The test never
// creates the bucket, because the router answers before any bucket lookup.
const bucket = 'notification-destination-routes';

function makeDestinationRequest(method, path, callback) {
    makeRequest(
        {
            authCredentials,
            hostname: ipAddress,
            port: 8000,
            method,
            path,
            queryObj: { 'notification-destination': '' },
        },
        callback,
    );
}

describe('notification destination routes', () => {
    ['GET', 'PUT', 'DELETE'].forEach(method => {
        it(`should answer MethodNotAllowed to ${method} on a bucket`, done => {
            makeDestinationRequest(method, `/${bucket}`, (err, res) => {
                assert(err, 'expected an error');
                assert.strictEqual(err.code, 'MethodNotAllowed');
                assert.strictEqual(err.statusCode, 405);
                assert.strictEqual(res.statusCode, 405);
                done();
            });
        });
    });

    it('should answer 405 to HEAD on a bucket', done => {
        makeDestinationRequest('HEAD', `/${bucket}`, (err, res) => {
            // A HEAD answer has no body, so there is no error to parse from it.
            assert.ifError(err);
            assert.strictEqual(res.statusCode, 405);
            done();
        });
    });

    ['PUT', 'POST', 'DELETE'].forEach(method => {
        it(`should answer InvalidArgument to ${method} on the service with no name`, done => {
            makeDestinationRequest(method, '/', (err, res) => {
                assert(err, 'expected an error');
                assert.strictEqual(err.code, 'InvalidArgument');
                assert.strictEqual(err.statusCode, 400);
                assert.strictEqual(res.statusCode, 400);
                done();
            });
        });
    });
});

// The destination calls follow the flag as the server reads it. The CI job
// that enables the flag gives the test runner the same environment and
// config as the server.
const destinationApiOn = config.notificationDestinationApi.enabled;
const describeOn = destinationApiOn ? describe : describe.skip;
const describeOff = destinationApiOn ? describe.skip : describe;
// The IAM cases need a real Vault: the in-memory one skips IAM policies.
const describeIam = destinationApiOn && config.backends.auth !== 'mem' ? describe : describe.skip;

// The IAM endpoint of Vault. IAM_ENDPOINT comes first, as in
// tests/functional/scripts/ensureServiceUser.js.
function iamEndpoint() {
    return process.env.IAM_ENDPOINT || `http://${config.vaultd?.host || 'localhost'}:8600`;
}

// The STS endpoint of the same Vault as the IAM endpoint, on the port that
// tests/functional/aws-node-sdk/test/bucket/bucketPolicyBypassPort.js uses.
// Thus the role and its session come from one Vault.
function stsEndpoint() {
    const url = new URL(iamEndpoint());
    url.port = '8650';
    return url.origin;
}

function makeIamClient() {
    const iamConfig = getConfig('default', { region: 'us-east-1' });
    iamConfig.endpoint = iamEndpoint();
    return new IAMClient(iamConfig);
}

const policyNameOf = userName => `${userName}-policy`;

// Run one clean-up step. An entity that does not exist is fine. Log any
// other error and go on, so that one failed step never leaves the rest of
// the IAM caller behind.
async function cleanUpStep(what, step) {
    try {
        await step();
    } catch (err) {
        if (err.name !== 'NoSuchEntityException') {
            process.stderr.write(`IAM clean-up: could not ${what}: ${err.name}: ${err.message}\n`);
        }
    }
}

/**
 * Remove the IAM caller that createIamCaller makes, or what a setup that
 * stopped halfway left of it: its access keys, its policy, then the user.
 * Each step lists what exists.
 * @param {IAMClient} iamClient - the IAM client of Vault
 * @param {string} userName - the name of the IAM user
 * @return {Promise<undefined>} - resolves once every step ran
 */
async function removeIamCaller(iamClient, userName) {
    let keys = [];
    await cleanUpStep(`list the access keys of ${userName}`, async () => {
        const res = await iamClient.send(new ListAccessKeysCommand({ UserName: userName }));
        keys = res.AccessKeyMetadata || [];
    });
    for (const { AccessKeyId } of keys) {
        await cleanUpStep(`delete the access key ${AccessKeyId}`, () =>
            iamClient.send(new DeleteAccessKeyCommand({ UserName: userName, AccessKeyId })),
        );
    }
    let attached = [];
    await cleanUpStep(`list the policies of ${userName}`, async () => {
        const res = await iamClient.send(new ListAttachedUserPoliciesCommand({ UserName: userName }));
        attached = res.AttachedPolicies || [];
    });
    for (const { PolicyArn } of attached) {
        await cleanUpStep(`detach the policy ${PolicyArn}`, () =>
            iamClient.send(new DetachUserPolicyCommand({ UserName: userName, PolicyArn })),
        );
    }
    // A setup can stop after it creates the policy and before it attaches it.
    // Thus look for the policy by its name too.
    const named = [];
    await cleanUpStep(`list the policy of ${userName}`, async () => {
        let marker;
        do {
            const res = await iamClient.send(new ListPoliciesCommand({ Scope: 'Local', Marker: marker }));
            named.push(...(res.Policies || []).filter(policy => policy.PolicyName === policyNameOf(userName)));
            marker = res.IsTruncated ? res.Marker : undefined;
        } while (marker);
    });
    const policyArns = new Set([...attached.map(policy => policy.PolicyArn), ...named.map(policy => policy.Arn)]);
    for (const policyArn of policyArns) {
        await cleanUpStep(`delete the policy ${policyArn}`, () =>
            iamClient.send(new DeletePolicyCommand({ PolicyArn: policyArn })),
        );
    }
    await cleanUpStep(`delete the user ${userName}`, () =>
        iamClient.send(new DeleteUserCommand({ UserName: userName })),
    );
}

/**
 * Create an IAM user of the test account with an access key. When the test
 * gives an action and a resource, the user gets a policy that allows that
 * action on that resource only. Any leftover of that user goes first.
 * @param {IAMClient} iamClient - the IAM client of Vault
 * @param {string} userName - the name of the IAM user
 * @param {object} [allow] - { action, resource } of the policy
 * @return {Promise<object>} - the credentials that sign the requests of the
 * user
 */
async function createIamCaller(iamClient, userName, allow) {
    await removeIamCaller(iamClient, userName);
    await iamClient.send(new CreateUserCommand({ UserName: userName }));
    if (allow) {
        const { Policy } = await iamClient.send(
            new CreatePolicyCommand({
                PolicyName: policyNameOf(userName),
                PolicyDocument: JSON.stringify({
                    Version: '2012-10-17',
                    Statement: [{ Effect: 'Allow', Action: [allow.action], Resource: [allow.resource] }],
                }),
            }),
        );
        await iamClient.send(new AttachUserPolicyCommand({ UserName: userName, PolicyArn: Policy.Arn }));
    }
    const { AccessKey } = await iamClient.send(new CreateAccessKeyCommand({ UserName: userName }));
    return { accessKey: AccessKey.AccessKeyId, secretKey: AccessKey.SecretAccessKey };
}

/**
 * Remove the role and the IAM user that createRoleCaller makes, or what a
 * setup that stopped halfway left of them: the policies of the role, the
 * role, then the user. Each step lists what exists.
 * @param {IAMClient} iamClient - the IAM client of Vault
 * @param {string} roleName - the name of the role
 * @param {string} userName - the name of the IAM user that assumes the role
 * @return {Promise<undefined>} - resolves once every step ran
 */
async function removeRoleCaller(iamClient, roleName, userName) {
    let attached = [];
    await cleanUpStep(`list the policies of the role ${roleName}`, async () => {
        const res = await iamClient.send(new ListAttachedRolePoliciesCommand({ RoleName: roleName }));
        attached = res.AttachedPolicies || [];
    });
    for (const { PolicyArn } of attached) {
        await cleanUpStep(`detach the policy ${PolicyArn}`, () =>
            iamClient.send(new DetachRolePolicyCommand({ RoleName: roleName, PolicyArn })),
        );
    }
    // A setup can stop after it creates the policy and before it attaches it.
    // Thus look for the policy by its name too.
    const named = [];
    await cleanUpStep(`list the policy of the role ${roleName}`, async () => {
        let marker;
        do {
            const res = await iamClient.send(new ListPoliciesCommand({ Scope: 'Local', Marker: marker }));
            named.push(...(res.Policies || []).filter(policy => policy.PolicyName === policyNameOf(roleName)));
            marker = res.IsTruncated ? res.Marker : undefined;
        } while (marker);
    });
    const policyArns = new Set([...attached.map(policy => policy.PolicyArn), ...named.map(policy => policy.Arn)]);
    for (const policyArn of policyArns) {
        await cleanUpStep(`delete the policy ${policyArn}`, () =>
            iamClient.send(new DeletePolicyCommand({ PolicyArn: policyArn })),
        );
    }
    await cleanUpStep(`delete the role ${roleName}`, () =>
        iamClient.send(new DeleteRoleCommand({ RoleName: roleName })),
    );
    await removeIamCaller(iamClient, userName);
}

/**
 * Create a role of the test account with a policy that allows one action on
 * one resource, and an IAM user that may assume it. Vault lets no account
 * assume a role, so the user assumes it. Any leftover of the role or of the
 * user goes first.
 * @param {IAMClient} iamClient - the IAM client of Vault
 * @param {string} roleName - the name of the role
 * @param {string} userName - the name of the IAM user that assumes the role
 * @param {object} allow - { action, resource } of the policy of the role
 * @return {Promise<object>} - the temporary credentials of a session of the
 * role, which sign its requests, and the Arn of the session
 */
async function createRoleCaller(iamClient, roleName, userName, allow) {
    await removeRoleCaller(iamClient, roleName, userName);
    const { Role } = await iamClient.send(
        new CreateRoleCommand({
            RoleName: roleName,
            AssumeRolePolicyDocument: JSON.stringify({
                Version: '2012-10-17',
                Statement: [{ Effect: 'Allow', Principal: '*', Action: 'sts:AssumeRole' }],
            }),
        }),
    );
    const { Policy } = await iamClient.send(
        new CreatePolicyCommand({
            PolicyName: policyNameOf(roleName),
            PolicyDocument: JSON.stringify({
                Version: '2012-10-17',
                Statement: [{ Effect: 'Allow', Action: [allow.action], Resource: [allow.resource] }],
            }),
        }),
    );
    await iamClient.send(new AttachRolePolicyCommand({ RoleName: roleName, PolicyArn: Policy.Arn }));
    // In the same account, Vault checks only the trust policy, which names
    // any principal. Thus the user needs no policy.
    const user = await createIamCaller(iamClient, userName);
    const stsConfig = getConfig('default', {
        region: 'us-east-1',
        credentials: { accessKeyId: user.accessKey, secretAccessKey: user.secretKey },
    });
    stsConfig.endpoint = stsEndpoint();
    const { Credentials, AssumedRoleUser } = await new STSClient(stsConfig).send(
        new AssumeRoleCommand({ RoleArn: Role.Arn, RoleSessionName: uniqueName('destination-session') }),
    );
    return {
        accessKey: Credentials.AccessKeyId,
        secretKey: Credentials.SecretAccessKey,
        sessionToken: Credentials.SessionToken,
        arn: AssumedRoleUser.Arn,
    };
}

const saslSslBody =
    '<NotificationDestination>' +
    '<Type>kafka</Type>' +
    '<Connection>' +
    '<Brokers><Broker>broker1.example.com:9093</Broker></Brokers><Topic>bucket-events</Topic>' +
    '<RequiredAcks>-1</RequiredAcks><CompressionType>zstd</CompressionType>' +
    '</Connection>' +
    '<Auth>' +
    '<Type>sasl_ssl</Type>' +
    '<Sasl><Mechanism>SCRAM-SHA-512</Mechanism><Username>events</Username><Password>secret</Password></Sasl>' +
    '<Tls><CaCertificate>-----BEGIN CERTIFICATE-----...</CaCertificate></Tls>' +
    '</Auth>' +
    '</NotificationDestination>';

// Each run uses names of its own. Thus runs that share a server, or a run
// that stopped before its clean-up, never meet each other's names.
const runId = crypto.randomBytes(4).toString('hex');
const uniqueName = prefix => `${prefix}-${runId}`;

function destinationRequest(method, queryObj, requestBody, credentials = authCredentials) {
    return new Promise(resolve =>
        makeS3Request(
            {
                method,
                authCredentials: credentials,
                queryObj: { 'notification-destination': '', ...queryObj },
                requestBody,
            },
            (err, res) => resolve({ err, res }),
        ),
    );
}

const getDestination = (name, credentials) => destinationRequest('GET', { name }, undefined, credentials);
const updateDestination = (name, body, credentials) => destinationRequest('POST', { name }, body, credentials);
const deleteDestination = (name, credentials) => destinationRequest('DELETE', { name }, undefined, credentials);

// Every destination that a Create may have made, with the credentials of
// its account. Thus each test deletes what it created when it ends. The
// list keeps each Create that got no 4xx answer: a 200, a 5xx or no
// answer. A 5xx or a lost answer can follow a write that landed. The list
// keeps no anonymous Create. An anonymous Create writes nothing, and its
// clean-up Delete would answer AccessDenied. createAsUser keeps each Create
// of its IAM user, with the account credentials, also one that answers 403.
let createdDestinations = [];

async function createDestination(name, body, credentials) {
    const result = await destinationRequest('PUT', { name }, body, credentials);
    const statusCode = result.res?.statusCode;
    const clientError = statusCode >= 400 && statusCode < 500;
    if (credentials !== null && !clientError) {
        createdDestinations.push({ name, credentials });
    }
    return result;
}

// Delete what the test created, with no throw, so that the other clean-up
// steps of the test still run. A test may have deleted some already, so
// NoSuchDestination is fine. Keep any other answer for the check of the
// root after hook below.
const cleanUpFailures = [];

async function deleteCreatedDestinations() {
    const created = createdDestinations;
    createdDestinations = [];
    for (const { name, credentials } of created) {
        const { err, res } = await deleteDestination(name, credentials);
        if (err && err.code !== 'NoSuchDestination') {
            cleanUpFailures.push(`${name}: ${err.code} ${res?.statusCode}`);
        }
    }
}

// This after hook is at the top level, so Mocha runs it on its root suite:
// once, after the whole run, not at the end of this file.
after(() => {
    assert.deepStrictEqual(cleanUpFailures, [], 'some destinations or buckets could not be deleted');
});

const escapeRegExp = text => text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

// The text of each element of that name in an XML body.
function elementValues(body, element) {
    return [...body.matchAll(new RegExp(`<${element}>([^<]*)</${element}>`, 'g'))].map(([, value]) => value);
}

function assertError({ err, res }, code, statusCode) {
    assert(err, `expected ${code}, got ${res?.statusCode}`);
    assert.strictEqual(err.code, code);
    assert.strictEqual(res?.statusCode, statusCode);
}

// A destination name that no other test of the run uses. Thus an IAM test
// creates destinations of its own and reads none that another test left.
let nameSequence = 0;
const testName = prefix => uniqueName(`${prefix}-${++nameSequence}`);

// Create a destination of the test account, and return its Arn: the Arn
// that Get answers is the resource that a policy names.
async function createDestinationArn(name) {
    assert.ifError((await createDestination(name, saslSslBody)).err);
    const { err, res } = await getDestination(name);
    assert.ifError(err);
    return elementValues(res.body, 'Arn')[0];
}

describeOff('notification destination calls with the API off', () => {
    [
        ['CreateNotificationDestination', 'PUT', { name: 'orders' }, saslSslBody],
        ['UpdateNotificationDestination', 'POST', { name: 'orders' }, saslSslBody],
        ['GetNotificationDestination', 'GET', { name: 'orders' }],
        ['DeleteNotificationDestination', 'DELETE', { name: 'orders' }],
        ['ListNotificationDestinations', 'GET', {}],
    ].forEach(([operation, method, query, body]) => {
        it(`should answer NotImplemented to ${operation}`, async () => {
            assertError(await destinationRequest(method, query, body), 'NotImplemented', 501);
        });
    });
});

describeOn('CreateNotificationDestination', () => {
    afterEach(deleteCreatedDestinations);

    it('should create a destination and answer 200 with no body', async () => {
        const mtlsBody = saslSslBody.replace(
            /<Auth>.*<\/Auth>/,
            '<Auth><Type>mtls</Type><Tls><ClientCertificate>cert</ClientCertificate>' +
                '<ClientKey>key</ClientKey></Tls></Auth>',
        );
        const { err, res } = await createDestination(uniqueName('orders'), mtlsBody);
        assert.ifError(err);
        assert.strictEqual(res.statusCode, 200);
        assert.strictEqual(res.body, '');
    });

    it('should answer DestinationAlreadyExists to a second Create of the name', async () => {
        const name = uniqueName('twice');
        const first = await createDestination(name, saslSslBody);
        assert.ifError(first.err);
        assertError(await createDestination(name, saslSslBody), 'DestinationAlreadyExists', 409);
    });

    it('should answer DestinationAlreadyExists to the name of a global destination', async function globalName() {
        const globalDestination = (config.bucketNotificationDestinations || [])[0];
        if (!globalDestination) {
            // The unit tests cover this case. This config has no global destination.
            this.skip();
        }
        assertError(await createDestination(globalDestination.resource, saslSslBody), 'DestinationAlreadyExists', 409);
    });

    it('should answer AccessDenied to an anonymous request', async () => {
        assertError(await createDestination(uniqueName('anonymous'), saslSslBody, null), 'AccessDenied', 403);
    });

    it('should answer InvalidDestination to a name outside the grammar', async () => {
        assertError(await createDestination('bad/name', saslSslBody), 'InvalidDestination', 400);
    });

    [
        ['a Type other than kafka', ['<Type>kafka</Type>', '<Type>rabbitmq</Type>']],
        ['a broker with a space', ['broker1.example.com:9093', 'bad host:9093']],
        [
            '11 brokers',
            [/<Brokers>.*<\/Brokers>/, `<Brokers>${'<Broker>broker1.example.com:9093</Broker>'.repeat(11)}</Brokers>`],
        ],
        ['a broker with port 0', ['broker1.example.com:9093', 'broker1.example.com:0']],
        ['an IPv6 broker with no brackets', ['broker1.example.com:9093', 'fd00::1:9093']],
        ['a loopback IPv4 broker', ['broker1.example.com:9093', '127.0.0.1:9092']],
        ['a loopback IPv6 broker', ['broker1.example.com:9093', '[::1]:9092']],
        ['a link-local broker', ['broker1.example.com:9093', '169.254.169.254:80']],
        ['an unspecified broker', ['broker1.example.com:9093', '0.0.0.0:9092']],
        ['the old Host and Port', [/<Brokers>.*<\/Brokers>/, '<Host>broker1.example.com</Host><Port>9093</Port>']],
        ['a Topic with a space', ['bucket-events', 'bucket events']],
        ['a Topic of 250 letters', ['bucket-events', 'a'.repeat(250)]],
        ['the Topic ..', ['bucket-events', '..']],
        ['a SASL type with no Sasl block', [/<Sasl>.*<\/Sasl>/, '']],
        ['the GSSAPI mechanism', ['SCRAM-SHA-512', 'GSSAPI']],
        [
            'mtls with no client key',
            [
                /<Auth>.*<\/Auth>/,
                '<Auth><Type>mtls</Type><Tls><ClientCertificate>cert</ClientCertificate></Tls></Auth>',
            ],
        ],
    ].forEach(([what, [from, to]]) => {
        it(`should answer InvalidDestination to ${what}`, async () => {
            const body = saslSslBody.replace(from, to);
            assert.notStrictEqual(body, saslSslBody);
            assertError(await createDestination(uniqueName('invalid'), body), 'InvalidDestination', 400);
        });
    });

    [
        ['an empty body', undefined],
        ['a broken body', '<NotificationDestination><Type>kafka'],
    ].forEach(([what, body]) => {
        it(`should answer MalformedXML to ${what}`, async () => {
            assertError(await createDestination(uniqueName('malformed'), body), 'MalformedXML', 400);
        });
    });

    it('should accept the sasl_ssl example with a Tls CA', async () => {
        const { err, res } = await createDestination(uniqueName('example'), saslSslBody);
        assert.ifError(err);
        assert.strictEqual(res.statusCode, 200);
    });

    it('should accept a broker at a private address', async () => {
        const body = saslSslBody.replace('broker1.example.com:9093', '10.1.2.3:9092');
        assert.notStrictEqual(body, saslSslBody);
        const { err, res } = await createDestination(uniqueName('private'), body);
        assert.ifError(err);
        assert.strictEqual(res.statusCode, 200);
    });
});

describeOn('GetNotificationDestination', () => {
    afterEach(deleteCreatedDestinations);

    // Strings that only a secret field holds, so that finding one in a body
    // means a secret leaked.
    const secrets = {
        username: 'sentinel-user-3e8d',
        password: 'sentinel-pass-3e8d',
        clientKey: 'sentinel-key-3e8d',
        clientKeyPassword: 'sentinel-keypass-3e8d',
    };
    const brokers = ['broker2.example.com:9093', 'broker1.example.com:9094'];
    const connection =
        '<Connection>' +
        `<Brokers>${brokers.map(broker => `<Broker>${broker}</Broker>`).join('')}</Brokers>` +
        '<Topic>bucket-events</Topic><RequiredAcks>1</RequiredAcks><CompressionType>lz4</CompressionType>' +
        '</Connection>';
    const bodies = {
        // eslint-disable-next-line camelcase
        sasl_ssl:
            `<NotificationDestination><Type>kafka</Type>${connection}` +
            '<Auth><Type>sasl_ssl</Type>' +
            `<Sasl><Mechanism>SCRAM-SHA-256</Mechanism><Username>${secrets.username}</Username><Password>${secrets.password}</Password></Sasl>` +
            '<Tls><CaCertificate>ca-cert</CaCertificate></Tls>' +
            '</Auth></NotificationDestination>',
        mtls:
            `<NotificationDestination><Type>kafka</Type>${connection}` +
            '<Auth><Type>mtls</Type><Tls><ClientCertificate>client-cert</ClientCertificate>' +
            `<ClientKey>${secrets.clientKey}</ClientKey><ClientKeyPassword>${secrets.clientKeyPassword}</ClientKeyPassword>` +
            '</Tls></Auth></NotificationDestination>',
    };

    Object.keys(bodies).forEach(authType => {
        it(`should answer every field of a ${authType} destination, and no secret`, async () => {
            const name = uniqueName(`get-${authType}`);
            const created = await createDestination(name, bodies[authType]);
            assert.ifError(created.err);
            const { err, res } = await getDestination(name);
            assert.ifError(err);
            assert.strictEqual(res.statusCode, 200);
            const { body } = res;
            assert.match(body, /^<\?xml version="1\.0" encoding="UTF-8"\?><NotificationDestination>/);
            assert.deepStrictEqual(elementValues(body, 'Name'), [name]);
            const [accountId] = elementValues(body, 'AccountId');
            assert.match(accountId, /^[0-9]{12}$/);
            assert.deepStrictEqual(elementValues(body, 'Arn'), [`arn:scality:bucketnotif::${accountId}:${name}`]);
            assert.match(
                body,
                new RegExp(
                    escapeRegExp(`<Type>kafka</Type>${connection}<Auth><Type>${authType}</Type></Auth><CreatedAt>`),
                ),
            );
            Object.values(secrets).forEach(secret => assert.doesNotMatch(body, new RegExp(secret)));
            assert.doesNotMatch(body, /<Sasl>|<Tls>|<Username>|<Password>|<ClientKey>|client-cert|ca-cert/);
        });
    });

    it('should answer the brokers in the order they were created', async () => {
        const name = uniqueName('get-brokers');
        assert.ifError((await createDestination(name, bodies.mtls)).err);
        const { err, res } = await getDestination(name);
        assert.ifError(err);
        assert.deepStrictEqual(elementValues(res.body, 'Broker'), brokers);
    });

    it('should answer CreatedAt and UpdatedAt in ISO 8601 UTC, to the millisecond', async () => {
        const name = uniqueName('get-times');
        const before = Date.now();
        assert.ifError((await createDestination(name, bodies.mtls)).err);
        const { err, res } = await getDestination(name);
        assert.ifError(err);
        const [createdAt] = elementValues(res.body, 'CreatedAt');
        const [updatedAt] = elementValues(res.body, 'UpdatedAt');
        assert.match(createdAt, /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/);
        assert.strictEqual(updatedAt, createdAt);
        assert(Date.parse(createdAt) >= before, `${createdAt} is before the Create`);
        assert(Date.parse(createdAt) <= Date.now(), `${createdAt} is after the Get`);
    });

    it('should answer NoSuchDestination to an unknown name', async () => {
        assertError(await getDestination(uniqueName('unknown')), 'NoSuchDestination', 404);
    });

    it('should answer InvalidDestination to a name outside the grammar', async () => {
        assertError(await getDestination('bad/name'), 'InvalidDestination', 400);
    });

    it('should answer AccessDenied to an anonymous request', async () => {
        assertError(await getDestination(uniqueName('anonymous'), null), 'AccessDenied', 403);
    });
});

describeOn('ListNotificationDestinations', () => {
    const listDestinations = (queryObj, credentials) => destinationRequest('GET', queryObj, undefined, credentials);
    const listedNames = body =>
        [...body.matchAll(/<NotificationDestination><Name>([^<]*)<\/Name>/g)].map(([, name]) => name);
    // The other tests of this file create names of their own in the same
    // account, and another run may share the server. Thus the names here
    // share one prefix that no other test uses, and each page starts after
    // that prefix. Each test gets a prefix and destinations of its own.
    const lisa = getCredentials('lisa');
    const lisaCredentials = { accessKey: lisa.accessKeyId, secretKey: lisa.secretAccessKey };
    let prefix;
    let names;
    let lisaName;

    afterEach(deleteCreatedDestinations);

    beforeEach(async () => {
        prefix = testName('zz-list');
        names = ['a', 'b', 'c'].map(suffix => `${prefix}-${suffix}`);
        lisaName = `${prefix}-lisa`;
        assert.notStrictEqual(lisaCredentials.accessKey, authCredentials.accessKey, 'a second account is needed');
        for (const name of [names[2], names[0], names[1]]) {
            assert.ifError((await createDestination(name, saslSslBody)).err);
        }
        assert.ifError((await createDestination(lisaName, saslSslBody, lisaCredentials)).err);
    });

    it('should page through three names with max-items 2, NextMarker then marker', async () => {
        const first = await listDestinations({ 'max-items': '2', 'marker': `${prefix}-` });
        assert.ifError(first.err);
        assert.strictEqual(first.res.statusCode, 200);
        assert.match(
            first.res.body,
            /^<\?xml version="1\.0" encoding="UTF-8"\?><ListNotificationDestinationsResult><IsTruncated>true<\/IsTruncated><NextMarker>/,
        );
        assert.doesNotMatch(first.res.body, /xmlns/);
        assert.deepStrictEqual(listedNames(first.res.body), names.slice(0, 2));
        assert.deepStrictEqual(elementValues(first.res.body, 'NextMarker'), [names[1]]);

        const second = await listDestinations({ 'max-items': '2', 'marker': names[1] });
        assert.ifError(second.err);
        const listed = listedNames(second.res.body);
        assert.strictEqual(listed[0], names[2]);
        assert.deepStrictEqual(
            listed.filter(name => name.startsWith(prefix)),
            [names[2]],
        );
        // A name that sorts after these may exist. NextMarker follows IsTruncated.
        const [isTruncated] = elementValues(second.res.body, 'IsTruncated');
        assert.deepStrictEqual(
            elementValues(second.res.body, 'NextMarker'),
            isTruncated === 'true' ? [listed[listed.length - 1]] : [],
        );
    });

    it('should page with the x-id query parameter that the client sends', async () => {
        // The client sends x-id on each List. A check of x-id, as the Veeam
        // route makes, would break the client.
        const { err, res } = await listDestinations({
            'x-id': 'ListNotificationDestinations',
            'max-items': '1',
            'marker': names[0],
        });
        assert.ifError(err);
        assert.strictEqual(res.statusCode, 200);
        assert.deepStrictEqual(listedNames(res.body), [names[1]]);
        assert.deepStrictEqual(elementValues(res.body, 'NextMarker'), [names[1]]);
    });

    it('should answer each entry as Get does, with no secret', async () => {
        const { err, res } = await listDestinations({ 'max-items': '1', 'marker': `${prefix}-` });
        assert.ifError(err);
        const got = await getDestination(names[0]);
        assert.ifError(got.err);
        const entry = got.res.body.replace('<?xml version="1.0" encoding="UTF-8"?>', '');
        assert.match(res.body, new RegExp(escapeRegExp(entry)));
        assert.doesNotMatch(res.body, /<Sasl>|<Tls>|<Username>|<Password>|secret/);
    });

    it('should answer IsTruncated false and no entry after the last name', async () => {
        // No name of at most 128 characters sorts after 128 z.
        const { err, res } = await listDestinations({ marker: 'z'.repeat(128) });
        assert.ifError(err);
        assert.strictEqual(
            res.body,
            '<?xml version="1.0" encoding="UTF-8"?>' +
                '<ListNotificationDestinationsResult><IsTruncated>false</IsTruncated>' +
                '</ListNotificationDestinationsResult>',
        );
    });

    it('should never list the destinations of another account', async () => {
        const mine = await listDestinations({ 'max-items': '1000', 'marker': `${prefix}-` });
        assert.ifError(mine.err);
        assert.deepStrictEqual(
            listedNames(mine.res.body).filter(name => name.startsWith(prefix)),
            names,
        );

        const theirs = await listDestinations({ 'max-items': '1000', 'marker': `${prefix}-` }, lisaCredentials);
        assert.ifError(theirs.err);
        assert.deepStrictEqual(
            listedNames(theirs.res.body).filter(name => name.startsWith(prefix)),
            [lisaName],
        );
        const [lisaAccountId] = elementValues(theirs.res.body, 'AccountId');
        assert.notStrictEqual(lisaAccountId, elementValues(mine.res.body, 'AccountId')[0]);
    });

    ['0', '1001', 'abc', '2.5', '', '+5'].forEach(maxItems => {
        it(`should answer InvalidArgument to max-items '${maxItems}'`, async () => {
            assertError(await listDestinations({ 'max-items': maxItems }), 'InvalidArgument', 400);
        });
    });

    it('should answer AccessDenied to an anonymous request', async () => {
        assertError(await listDestinations({}, null), 'AccessDenied', 403);
    });
});

describeOn('UpdateNotificationDestination', () => {
    afterEach(deleteCreatedDestinations);

    const newBody = saslSslBody
        .replace(
            /<Brokers>.*<\/Brokers>/,
            '<Brokers><Broker>broker7.example.com:9094</Broker><Broker>broker8.example.com:9094</Broker></Brokers>',
        )
        .replace('bucket-events', 'updated-events');

    it('should replace the destination, keep CreatedAt, and answer 200 with no body', async () => {
        const name = uniqueName('update');
        assert.ifError((await createDestination(name, saslSslBody)).err);
        const created = await getDestination(name);
        assert.ifError(created.err);
        const [createdAt] = elementValues(created.res.body, 'CreatedAt');
        // UpdatedAt is to the millisecond. Let a few milliseconds pass, so
        // that UpdatedAt changes.
        await new Promise(resolve => setTimeout(resolve, 10));

        const { err, res } = await updateDestination(name, newBody);
        assert.ifError(err);
        assert.strictEqual(res.statusCode, 200);
        assert.strictEqual(res.body, '');

        const got = await getDestination(name);
        assert.ifError(got.err);
        assert.deepStrictEqual(elementValues(got.res.body, 'Broker'), [
            'broker7.example.com:9094',
            'broker8.example.com:9094',
        ]);
        assert.deepStrictEqual(elementValues(got.res.body, 'Topic'), ['updated-events']);
        assert.deepStrictEqual(elementValues(got.res.body, 'CreatedAt'), [createdAt]);
        const [updatedAt] = elementValues(got.res.body, 'UpdatedAt');
        assert.match(updatedAt, /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/);
        assert(Date.parse(updatedAt) > Date.parse(createdAt), `${updatedAt} is not after ${createdAt}`);
    });

    it('should answer NoSuchDestination to an unknown name', async () => {
        assertError(await updateDestination(uniqueName('unknown'), newBody), 'NoSuchDestination', 404);
    });

    it('should answer InvalidDestination to an invalid body, and leave the destination unchanged', async () => {
        const name = uniqueName('update-invalid');
        assert.ifError((await createDestination(name, saslSslBody)).err);
        const original = await getDestination(name);
        assert.ifError(original.err);
        const body = newBody.replace('broker7.example.com:9094', 'broker7.example.com:0');
        assert.notStrictEqual(body, newBody);
        assertError(await updateDestination(name, body), 'InvalidDestination', 400);
        const got = await getDestination(name);
        assert.ifError(got.err);
        assert.strictEqual(got.res.body, original.res.body);
    });

    it('should answer NoSuchDestination to the name of another account, and leave its destination unchanged', async () => {
        const lisa = getCredentials('lisa');
        const lisaCredentials = { accessKey: lisa.accessKeyId, secretKey: lisa.secretAccessKey };
        assert.notStrictEqual(lisaCredentials.accessKey, authCredentials.accessKey, 'a second account is needed');
        const name = uniqueName('update-lisa');
        assert.ifError((await createDestination(name, saslSslBody, lisaCredentials)).err);
        const original = await getDestination(name, lisaCredentials);
        assert.ifError(original.err);
        assertError(await updateDestination(name, newBody), 'NoSuchDestination', 404);
        const got = await getDestination(name, lisaCredentials);
        assert.ifError(got.err);
        assert.strictEqual(got.res.body, original.res.body);
    });

    it('should answer InvalidDestination to a name outside the grammar', async () => {
        assertError(await updateDestination('bad/name', newBody), 'InvalidDestination', 400);
    });

    it('should answer AccessDenied to an anonymous request', async () => {
        assertError(await updateDestination(uniqueName('anonymous'), newBody, null), 'AccessDenied', 403);
    });
});

describeOn('DeleteNotificationDestination', () => {
    afterEach(deleteCreatedDestinations);

    const listDestinations = queryObj => destinationRequest('GET', queryObj);
    const listedNames = body =>
        [...body.matchAll(/<NotificationDestination><Name>([^<]*)<\/Name>/g)].map(([, value]) => value);

    it('should delete the destination and answer 204 with no body, then Get answers 404', async () => {
        const name = uniqueName('delete');
        assert.ifError((await createDestination(name, saslSslBody)).err);
        const { err, res } = await deleteDestination(name);
        assert.ifError(err);
        assert.strictEqual(res.statusCode, 204);
        assert.strictEqual(res.body, '');
        assertError(await getDestination(name), 'NoSuchDestination', 404);
    });

    it('should answer NoSuchDestination to an unknown name', async () => {
        assertError(await deleteDestination(uniqueName('unknown')), 'NoSuchDestination', 404);
    });

    it('should answer NoSuchDestination to a second Delete of the name', async () => {
        const name = uniqueName('delete-twice');
        assert.ifError((await createDestination(name, saslSslBody)).err);
        assert.ifError((await deleteDestination(name)).err);
        assertError(await deleteDestination(name), 'NoSuchDestination', 404);
    });

    it('should let the name be created again after a Delete', async () => {
        const name = uniqueName('delete-again');
        assert.ifError((await createDestination(name, saslSslBody)).err);
        assert.ifError((await deleteDestination(name)).err);
        const body = saslSslBody.replace('bucket-events', 'again-events');
        assert.notStrictEqual(body, saslSslBody);
        const { err, res } = await createDestination(name, body);
        assert.ifError(err);
        assert.strictEqual(res.statusCode, 200);
        const got = await getDestination(name);
        assert.ifError(got.err);
        assert.deepStrictEqual(elementValues(got.res.body, 'Topic'), ['again-events']);
    });

    it('should no longer list the name after a Delete', async () => {
        // A prefix of its own, so that the other names of the account never
        // show in the page.
        const prefix = uniqueName('zz-delete-list');
        const [kept, deleted] = [`${prefix}-a`, `${prefix}-b`];
        assert.ifError((await createDestination(kept, saslSslBody)).err);
        assert.ifError((await createDestination(deleted, saslSslBody)).err);
        const page = async () => {
            const { err, res } = await listDestinations({ 'max-items': '1000', 'marker': `${prefix}-` });
            assert.ifError(err);
            return listedNames(res.body).filter(name => name.startsWith(prefix));
        };
        assert.deepStrictEqual(await page(), [kept, deleted]);
        assert.ifError((await deleteDestination(deleted)).err);
        assert.deepStrictEqual(await page(), [kept]);
    });

    it('should answer InvalidDestination to a name outside the grammar', async () => {
        assertError(await deleteDestination('bad/name'), 'InvalidDestination', 400);
    });

    it('should answer AccessDenied to an anonymous request, and leave the destination unchanged', async () => {
        const name = uniqueName('delete-anonymous');
        assert.ifError((await createDestination(name, saslSslBody)).err);
        assertError(await deleteDestination(name, null), 'AccessDenied', 403);
        assert.ifError((await getDestination(name)).err);
    });

    it('should answer NoSuchDestination to the name of another account, and leave its destination unchanged', async () => {
        const lisa = getCredentials('lisa');
        const lisaCredentials = { accessKey: lisa.accessKeyId, secretKey: lisa.secretAccessKey };
        assert.notStrictEqual(lisaCredentials.accessKey, authCredentials.accessKey, 'a second account is needed');
        const name = uniqueName('delete-lisa');
        assert.ifError((await createDestination(name, saslSslBody, lisaCredentials)).err);
        const original = await getDestination(name, lisaCredentials);
        assert.ifError(original.err);
        assertError(await deleteDestination(name), 'NoSuchDestination', 404);
        const got = await getDestination(name, lisaCredentials);
        assert.ifError(got.err);
        assert.strictEqual(got.res.body, original.res.body);
    });
});

function secondAccountCredentials() {
    const lisa = getCredentials('lisa');
    const credentials = { accessKey: lisa.accessKeyId, secretKey: lisa.secretAccessKey };
    assert.notStrictEqual(credentials.accessKey, authCredentials.accessKey, 'a second account is needed');
    return credentials;
}

// A request on a bucket. A body gets its Content-MD5, which the bucket
// configuration calls need.
function bucketRequest(method, bucketName, queryObj, requestBody, credentials = authCredentials) {
    const headers = {};
    if (requestBody !== undefined) {
        headers['content-md5'] = crypto.createHash('md5').update(requestBody).digest('base64');
    }
    return new Promise(resolve =>
        makeS3Request(
            { method, bucket: bucketName, queryObj, headers, requestBody, authCredentials: credentials },
            (err, res) => resolve({ err, res }),
        ),
    );
}

function notificationXml(...arns) {
    const rules = arns.map(
        (arn, i) =>
            `<QueueConfiguration><Id>rule-${i}</Id><Queue>${arn}</Queue>` +
            '<Event>s3:ObjectCreated:*</Event></QueueConfiguration>',
    );
    return `<NotificationConfiguration>${rules.join('')}</NotificationConfiguration>`;
}

const putNotification = (bucketName, arns, credentials) =>
    bucketRequest('PUT', bucketName, { notification: '' }, notificationXml(...arns), credentials);
const getNotification = bucketName => bucketRequest('GET', bucketName, { notification: '' });

// Every bucket that a test may have created. The name goes in the list
// before the Create, so that a Create with no answer is removed too.
let createdBuckets = [];

async function createBucket(bucketName) {
    createdBuckets.push(bucketName);
    const result = await bucketRequest('PUT', bucketName);
    assert.ifError(result.err);
}

async function deleteCreatedBuckets() {
    const buckets = createdBuckets;
    createdBuckets = [];
    for (const bucketName of buckets) {
        const { err, res } = await bucketRequest('DELETE', bucketName);
        if (err && err.code !== 'NoSuchBucket') {
            cleanUpFailures.push(`bucket ${bucketName}: ${err.code} ${res?.statusCode}`);
        }
    }
}

async function cleanUpBucketsAndDestinations() {
    await deleteCreatedBuckets();
    await deleteCreatedDestinations();
}

// The name of the first global destination of the config, if any.
const globalDestinationName = () => (config.bucketNotificationDestinations || [])[0]?.resource;

describeOn('PutBucketNotificationConfiguration with a tenant destination', () => {
    beforeEach(cleanUpBucketsAndDestinations);
    afterEach(cleanUpBucketsAndDestinations);

    async function bucketAndArn(prefix) {
        const bucketName = testName(prefix);
        await createBucket(bucketName);
        const arn = await createDestinationArn(testName(prefix));
        return { bucketName, arn };
    }

    it('should store a destination of the bucket owner, and answer it to Get', async () => {
        const { bucketName, arn } = await bucketAndArn('attach-owner');
        assert.ifError((await putNotification(bucketName, [arn])).err);
        const { err, res } = await getNotification(bucketName);
        assert.ifError(err);
        assert.deepStrictEqual(elementValues(res.body, 'Queue'), [arn]);
    });

    it('should store a global destination and a destination of the bucket owner together', async function both() {
        const globalName = globalDestinationName();
        if (!globalName) {
            // The unit tests cover this case. This config has no global destination.
            this.skip();
        }
        const globalArn = `arn:scality:bucketnotif:::${globalName}`;
        const { bucketName, arn } = await bucketAndArn('attach-both');
        assert.ifError((await putNotification(bucketName, [globalArn, arn])).err);
        const { err, res } = await getNotification(bucketName);
        assert.ifError(err);
        assert.deepStrictEqual(elementValues(res.body, 'Queue'), [globalArn, arn]);
    });

    it('should answer AccessDenied to a destination of another account', async () => {
        const bucketName = testName('attach-other');
        await createBucket(bucketName);
        const name = testName('attach-other');
        assert.ifError((await createDestination(name, saslSslBody, secondAccountCredentials())).err);
        const { err, res } = await getDestination(name, secondAccountCredentials());
        assert.ifError(err);
        const lisaArn = elementValues(res.body, 'Arn')[0];
        assertError(await putNotification(bucketName, [lisaArn]), 'AccessDenied', 403);
        const stored = await getNotification(bucketName);
        assert.ifError(stored.err);
        assert.deepStrictEqual(elementValues(stored.res.body, 'Queue'), []);
    });

    it('should answer InvalidArgument, with the ARN, to a destination that does not exist', async () => {
        const { bucketName, arn } = await bucketAndArn('attach-missing');
        const missingArn = arn.replace(/:[^:]*$/, `:${testName('missing')}`);
        const result = await putNotification(bucketName, [missingArn]);
        assertError(result, 'InvalidArgument', 400);
        assert.deepStrictEqual(elementValues(result.res.body, 'ArgumentName1'), [missingArn]);
        const stored = await getNotification(bucketName);
        assert.ifError(stored.err);
        assert.deepStrictEqual(elementValues(stored.res.body, 'Queue'), []);
    });

    it('should answer InvalidArgument, with the ARN, to an owner ARN with the name of a global destination', async function globalNameRefused() {
        const globalName = globalDestinationName();
        if (!globalName) {
            // The unit tests cover this case. This config has no global destination.
            this.skip();
        }
        const { bucketName, arn } = await bucketAndArn('attach-global-name');
        const globalNameArn = arn.replace(/:[^:]*$/, `:${globalName}`);
        const result = await putNotification(bucketName, [globalNameArn]);
        assertError(result, 'InvalidArgument', 400);
        assert.deepStrictEqual(elementValues(result.res.body, 'ArgumentName1'), [globalNameArn]);
        assert.deepStrictEqual(elementValues(result.res.body, 'ArgumentValue1'), [
            'The destination name is used by a global destination',
        ]);
        const stored = await getNotification(bucketName);
        assert.ifError(stored.err);
        assert.deepStrictEqual(elementValues(stored.res.body, 'Queue'), []);
    });

    it('should answer NoSuchBucket to an owner ARN with the name of a global destination on a missing bucket', async function globalNameNoBucket() {
        const globalName = globalDestinationName();
        if (!globalName) {
            // The unit tests cover this case. This config has no global destination.
            this.skip();
        }
        const arn = await createDestinationArn(testName('attach-global-nobucket'));
        const globalNameArn = arn.replace(/:[^:]*$/, `:${globalName}`);
        assertError(await putNotification(testName('attach-global-nobucket'), [globalNameArn]), 'NoSuchBucket', 404);
    });

    it('should answer NoSuchBucket to a bucket that does not exist', async () => {
        // The ARN names another account, so the attach gate would refuse it
        // with AccessDenied. NoSuchBucket proves that the bucket lookup
        // comes first.
        const arn = 'arn:scality:bucketnotif::000000000001:orders';
        assertError(await putNotification(testName('attach-nobucket'), [arn]), 'NoSuchBucket', 404);
    });

    it('should let a requester that a bucket policy allows attach only a destination of the bucket owner', async () => {
        const { bucketName, arn } = await bucketAndArn('attach-policy');
        const lisa = secondAccountCredentials();
        const lisaName = testName('attach-policy');
        assert.ifError((await createDestination(lisaName, saslSslBody, lisa)).err);
        const lisaDestination = await getDestination(lisaName, lisa);
        assert.ifError(lisaDestination.err);
        const lisaArn = elementValues(lisaDestination.res.body, 'Arn')[0];
        const lisaAccount = models.NotificationDestination.parseArn(lisaArn).accountId;
        const policy = JSON.stringify({
            Version: '2012-10-17',
            Statement: [
                {
                    Effect: 'Allow',
                    Principal: { AWS: `arn:aws:iam::${lisaAccount}:root` },
                    Action: ['s3:PutBucketNotification'],
                    Resource: [`arn:aws:s3:::${bucketName}`],
                },
            ],
        });
        assert.ifError((await bucketRequest('PUT', bucketName, { policy: '' }, policy)).err);
        assert.ifError((await putNotification(bucketName, [arn], lisa)).err);
        assertError(await putNotification(bucketName, [lisaArn], lisa), 'AccessDenied', 403);
        const stored = await getNotification(bucketName);
        assert.ifError(stored.err);
        assert.deepStrictEqual(elementValues(stored.res.body, 'Queue'), [arn]);
    });
});

describeOff('PutBucketNotificationConfiguration with the API off', () => {
    beforeEach(deleteCreatedBuckets);
    afterEach(deleteCreatedBuckets);

    it('should accept an ARN with an account by the name of a global destination', async function globalNameOff() {
        const globalName = globalDestinationName();
        if (!globalName) {
            // The unit tests cover this case. This config has no global destination.
            this.skip();
        }
        const bucketName = testName('attach-off');
        await createBucket(bucketName);
        const arn = `arn:scality:bucketnotif::123456789012:${globalName}`;
        assert.ifError((await putNotification(bucketName, [arn])).err);
    });

    it('should answer InvalidArgument, with the ARN, to an ARN with an account and a name that no global destination uses', async function unknownNameOff() {
        if (!globalDestinationName()) {
            // With no global destination list, the answer names no ARN.
            this.skip();
        }
        const bucketName = testName('attach-off-unknown');
        await createBucket(bucketName);
        const arn = 'arn:scality:bucketnotif::123456789012:orders';
        const result = await putNotification(bucketName, [arn]);
        assertError(result, 'InvalidArgument', 400);
        assert.deepStrictEqual(elementValues(result.res.body, 'ArgumentName1'), [arn]);
    });
});

// Create and Update by a user with no policy have blocks of their own.
describeIam('Get, List and Delete by an IAM user with no policy', () => {
    const iamClient = makeIamClient();
    const userName = uniqueName('destination-all-no-policy');
    let name;
    let credentials;

    beforeEach(async () => {
        name = testName('no-policy');
        assert.ifError((await createDestination(name, saslSslBody)).err);
        credentials = await createIamCaller(iamClient, userName);
    });

    afterEach(async () => {
        await deleteCreatedDestinations();
        await removeIamCaller(iamClient, userName);
    });

    [
        ['GetNotificationDestination', () => getDestination(name, credentials)],
        ['ListNotificationDestinations', () => destinationRequest('GET', {}, undefined, credentials)],
        ['DeleteNotificationDestination', () => deleteDestination(name, credentials)],
    ].forEach(([operation, call]) => {
        it(`should answer AccessDenied to ${operation}, and leave the destination unchanged`, async () => {
            assertError(await call(), 'AccessDenied', 403);
            const got = await getDestination(name);
            assert.ifError(got.err);
            assert.deepStrictEqual(elementValues(got.res.body, 'Topic'), ['bucket-events']);
        });
    });
});

describeIam('CreateNotificationDestination by an IAM user', () => {
    const iamClient = makeIamClient();
    const userName = uniqueName('destination-no-policy');
    let credentials;

    beforeEach(async () => {
        credentials = await createIamCaller(iamClient, userName);
    });

    afterEach(async () => {
        await deleteCreatedDestinations();
        await removeIamCaller(iamClient, userName);
    });

    it('should answer AccessDenied to a user with no policy', async () => {
        assertError(await createDestination(uniqueName('denied'), saslSslBody, credentials), 'AccessDenied', 403);
    });
});

describeIam('CreateNotificationDestination by an IAM user allowed on one destination', () => {
    const iamClient = makeIamClient();
    const userName = uniqueName('destination-create-one');
    let allowedName;
    let accountId;
    let credentials;

    beforeEach(async () => {
        allowedName = testName('create-allowed');
        // A destination of the account gives the account ID, and the Arn
        // that the policy of the user names. Vault then gives the account ID
        // of the user, so that CloudServer does not give both sides of the
        // check.
        const accountArn = await createDestinationArn(testName('create-account'));
        accountId = accountArn.split(':')[4];
        assert.match(accountId, /^[0-9]{12}$/);
        credentials = await createIamCaller(iamClient, userName, {
            action: 'scality:CreateBucketNotificationDestination',
            resource: accountArn.replace(/[^:]*$/, allowedName),
        });
        const { User } = await iamClient.send(new GetUserCommand({ UserName: userName }));
        assert.strictEqual(models.ARN.createFromString(User.Arn).getAccountId(), accountId);
    });

    afterEach(async () => {
        await deleteCreatedDestinations();
        await removeIamCaller(iamClient, userName);
    });

    // The user can only create. Thus the account deletes what the user
    // creates. Record the name before the Create, so that the account also
    // deletes a name whose Create got no answer.
    const createAsUser = name => {
        createdDestinations.push({ name, credentials: authCredentials });
        return destinationRequest('PUT', { name }, saslSslBody, credentials);
    };

    it('should create the destination that the policy names, in the account of the user', async () => {
        const created = await createAsUser(allowedName);
        assert.ifError(created.err);
        assert.strictEqual(created.res.statusCode, 200);
        const { err, res } = await getDestination(allowedName);
        assert.ifError(err);
        assert.deepStrictEqual(elementValues(res.body, 'AccountId'), [accountId]);
        assert.deepStrictEqual(elementValues(res.body, 'Arn'), [
            `arn:scality:bucketnotif::${accountId}:${allowedName}`,
        ]);
    });

    it('should answer AccessDenied to another name, and create nothing', async () => {
        const otherName = testName('create-other');
        assertError(await createAsUser(otherName), 'AccessDenied', 403);
        assertError(await getDestination(otherName), 'NoSuchDestination', 404);
    });
});

describeIam('CreateNotificationDestination by an assumed role allowed on one destination', () => {
    const iamClient = makeIamClient();
    const roleName = uniqueName('destination-create-role');
    const userName = uniqueName('destination-role-user');
    let allowedName;
    let accountId;
    let credentials;

    beforeEach(async () => {
        allowedName = testName('role-allowed');
        // A destination of the account gives the account ID, and the Arn
        // that the policy of the role names. Vault then gives the account ID
        // of the session, so that CloudServer does not give both sides of
        // the check.
        const accountArn = await createDestinationArn(testName('role-account'));
        accountId = accountArn.split(':')[4];
        assert.match(accountId, /^[0-9]{12}$/);
        credentials = await createRoleCaller(iamClient, roleName, userName, {
            action: 'scality:CreateBucketNotificationDestination',
            resource: accountArn.replace(/[^:]*$/, allowedName),
        });
        assert(credentials.sessionToken, 'AssumeRole gave no session token');
        assert.strictEqual(models.ARN.createFromString(credentials.arn).getAccountId(), accountId);
    });

    afterEach(async () => {
        await deleteCreatedDestinations();
        await removeRoleCaller(iamClient, roleName, userName);
    });

    // The role can only create. Thus the account deletes what the role
    // creates. Record the name before the Create, so that the account also
    // deletes a name whose Create got no answer.
    const createAsRole = name => {
        createdDestinations.push({ name, credentials: authCredentials });
        return destinationRequest('PUT', { name }, saslSslBody, credentials);
    };

    it('should create the destination that the policy names, in the account of the role', async () => {
        const created = await createAsRole(allowedName);
        assert.ifError(created.err);
        assert.strictEqual(created.res.statusCode, 200);
        const { err, res } = await getDestination(allowedName);
        assert.ifError(err);
        assert.deepStrictEqual(elementValues(res.body, 'AccountId'), [accountId]);
        assert.deepStrictEqual(elementValues(res.body, 'Arn'), [
            `arn:scality:bucketnotif::${accountId}:${allowedName}`,
        ]);
    });

    it('should answer AccessDenied to another name, and create nothing', async () => {
        // Vault also answers AccessDenied to a session token that it cannot
        // read. Thus the session first proves that it signs a request that
        // the policy of the role allows.
        assert.ifError((await createAsRole(allowedName)).err);
        const otherName = testName('role-other');
        assertError(await createAsRole(otherName), 'AccessDenied', 403);
        assertError(await getDestination(otherName), 'NoSuchDestination', 404);
    });
});

describeIam('GetNotificationDestination by an IAM user', () => {
    const iamClient = makeIamClient();
    const userName = uniqueName('destination-get-one');
    let allowedName;
    let otherName;
    let credentials;

    beforeEach(async () => {
        allowedName = testName('get-allowed');
        otherName = testName('get-other');
        const allowedArn = await createDestinationArn(allowedName);
        assert.ifError((await createDestination(otherName, saslSslBody)).err);
        credentials = await createIamCaller(iamClient, userName, {
            action: 'scality:GetBucketNotificationDestination',
            resource: allowedArn,
        });
    });

    afterEach(async () => {
        await deleteCreatedDestinations();
        await removeIamCaller(iamClient, userName);
    });

    it('should read the destination that the policy names', async () => {
        const { err, res } = await getDestination(allowedName, credentials);
        assert.ifError(err);
        assert.strictEqual(res.statusCode, 200);
        assert.deepStrictEqual(elementValues(res.body, 'Name'), [allowedName]);
    });

    it('should answer AccessDenied to another destination', async () => {
        assertError(await getDestination(otherName, credentials), 'AccessDenied', 403);
    });
});

describeIam('ListNotificationDestinations by an IAM user', () => {
    const iamClient = makeIamClient();
    // CloudServer authorizes List on every destination of the account. A
    // policy on the account wildcard allows it. A policy on one destination
    // does not.
    const userNames = {
        wildcard: uniqueName('destination-list-all'),
        one: uniqueName('destination-list-one'),
    };
    let listedName;
    let credentials;

    beforeEach(async () => {
        listedName = testName('list-iam');
        const destinationArn = await createDestinationArn(listedName);
        const resources = {
            wildcard: destinationArn.replace(/[^:]*$/, '*'),
            one: destinationArn,
        };
        credentials = {};
        for (const [kind, userName] of Object.entries(userNames)) {
            credentials[kind] = await createIamCaller(iamClient, userName, {
                action: 'scality:ListBucketNotificationDestinations',
                resource: resources[kind],
            });
        }
    });

    afterEach(async () => {
        await deleteCreatedDestinations();
        for (const userName of Object.values(userNames)) {
            await removeIamCaller(iamClient, userName);
        }
    });

    const listAs = kind =>
        destinationRequest(
            'GET',
            { 'max-items': '1', 'marker': listedName.slice(0, -1) },
            undefined,
            credentials[kind],
        );

    it('should list for a user allowed on every destination of the account', async () => {
        const { err, res } = await listAs('wildcard');
        assert.ifError(err);
        assert.strictEqual(res.statusCode, 200);
        assert.deepStrictEqual(elementValues(res.body, 'Name'), [listedName]);
    });

    it('should answer AccessDenied to a user allowed on one destination only', async () => {
        assertError(await listAs('one'), 'AccessDenied', 403);
    });
});

describeIam('UpdateNotificationDestination by an IAM user', () => {
    const iamClient = makeIamClient();
    const userName = uniqueName('destination-update-no-policy');
    let name;
    let credentials;

    beforeEach(async () => {
        name = testName('update-denied');
        assert.ifError((await createDestination(name, saslSslBody)).err);
        credentials = await createIamCaller(iamClient, userName);
    });

    afterEach(async () => {
        await deleteCreatedDestinations();
        await removeIamCaller(iamClient, userName);
    });

    it('should answer AccessDenied to a user with no policy, and leave the destination unchanged', async () => {
        const body = saslSslBody.replace('bucket-events', 'denied-events');
        assertError(await updateDestination(name, body, credentials), 'AccessDenied', 403);
        const got = await getDestination(name);
        assert.ifError(got.err);
        assert.deepStrictEqual(elementValues(got.res.body, 'Topic'), ['bucket-events']);
    });
});

describeIam('UpdateNotificationDestination by an IAM user allowed on one destination', () => {
    const iamClient = makeIamClient();
    const userName = uniqueName('destination-update-one');
    let allowedName;
    let otherName;
    let credentials;

    beforeEach(async () => {
        allowedName = testName('update-allowed');
        otherName = testName('update-other');
        const allowedArn = await createDestinationArn(allowedName);
        assert.ifError((await createDestination(otherName, saslSslBody)).err);
        credentials = await createIamCaller(iamClient, userName, {
            action: 'scality:UpdateBucketNotificationDestination',
            resource: allowedArn,
        });
    });

    afterEach(async () => {
        await deleteCreatedDestinations();
        await removeIamCaller(iamClient, userName);
    });

    const newBody = saslSslBody.replace('bucket-events', 'allowed-events');

    it('should update the destination that the policy names', async () => {
        const { err, res } = await updateDestination(allowedName, newBody, credentials);
        assert.ifError(err);
        assert.strictEqual(res.statusCode, 200);
        const got = await getDestination(allowedName);
        assert.ifError(got.err);
        assert.deepStrictEqual(elementValues(got.res.body, 'Topic'), ['allowed-events']);
    });

    it('should answer AccessDenied to another destination, and leave it unchanged', async () => {
        assertError(await updateDestination(otherName, newBody, credentials), 'AccessDenied', 403);
        const got = await getDestination(otherName);
        assert.ifError(got.err);
        assert.deepStrictEqual(elementValues(got.res.body, 'Topic'), ['bucket-events']);
    });
});

describeIam('DeleteNotificationDestination by an IAM user allowed on one destination', () => {
    const iamClient = makeIamClient();
    const userName = uniqueName('destination-delete-one');
    let allowedName;
    let otherName;
    let credentials;

    beforeEach(async () => {
        allowedName = testName('delete-allowed');
        otherName = testName('delete-other');
        const allowedArn = await createDestinationArn(allowedName);
        assert.ifError((await createDestination(otherName, saslSslBody)).err);
        credentials = await createIamCaller(iamClient, userName, {
            action: 'scality:DeleteBucketNotificationDestination',
            resource: allowedArn,
        });
    });

    afterEach(async () => {
        await deleteCreatedDestinations();
        await removeIamCaller(iamClient, userName);
    });

    it('should delete the destination that the policy names', async () => {
        const { err, res } = await deleteDestination(allowedName, credentials);
        assert.ifError(err);
        assert.strictEqual(res.statusCode, 204);
        assertError(await getDestination(allowedName), 'NoSuchDestination', 404);
    });

    it('should answer AccessDenied to another destination, and leave it unchanged', async () => {
        assertError(await deleteDestination(otherName, credentials), 'AccessDenied', 403);
        assert.ifError((await getDestination(otherName)).err);
    });
});

const recordReaderName = 'bnaas-record-reader';
const recordOtherName = 'bnaas-record-other';

// The internal record route answers only on the internal port, and only to
// the service user that the config names. The tests sign as the IAM user
// recordReaderName, as config.s3c.json names it. A config that names another
// service user, such as a deployed one, skips the block.
const describeInternalRecord =
    config.internalPort && config.notificationDestinationApi.serviceUserArn?.endsWith(`:user/${recordReaderName}`)
        ? describeIam
        : describe.skip;

// Make the two IAM users of the default account that the tests sign with,
// and return the credentials of each. createIamCaller removes a leftover of
// the same name first. No test changes these users.
async function createRecordReaders(iamClient) {
    return {
        reader: await createIamCaller(iamClient, recordReaderName),
        other: await createIamCaller(iamClient, recordOtherName),
    };
}

function recordRequest({ method = 'GET', queryObj, credentials, port = config.internalPort, jsonResponse = true }) {
    return new Promise(resolve =>
        makeRequest(
            {
                authCredentials: credentials,
                hostname: ipAddress,
                port,
                method,
                path: '/_/bnaas/destination',
                queryObj,
                jsonResponse,
            },
            (err, res) => resolve({ err, res }),
        ),
    );
}

describeInternalRecord('internal record route', () => {
    const iamClient = makeIamClient();
    let readers;
    let accountId;

    before(async () => {
        readers = await createRecordReaders(iamClient);
        const { User } = await iamClient.send(new GetUserCommand({ UserName: recordReaderName }));
        assert.strictEqual(
            User.Arn,
            config.notificationDestinationApi.serviceUserArn,
            'the default account is not the account of config.notificationDestinationApi.serviceUserArn',
        );
        accountId = User.Arn.split(':')[4];
    });

    after(async () => {
        await removeIamCaller(iamClient, recordReaderName);
        await removeIamCaller(iamClient, recordOtherName);
    });

    beforeEach(deleteCreatedDestinations);

    afterEach(deleteCreatedDestinations);

    it('should answer the record to the service user on the internal port', async () => {
        const name = testName('record');
        assert.ifError((await createDestination(name, saslSslBody)).err);
        const { err, res } = await recordRequest({ queryObj: { accountId, name }, credentials: readers.reader });
        assert.ifError(err);
        assert.strictEqual(res.statusCode, 200);
        const { record } = JSON.parse(res.body);
        assert.strictEqual(record.Name, name);
        assert.strictEqual(record.AccountId, accountId);
        assert.strictEqual(record.Arn, elementValues((await getDestination(name)).res.body, 'Arn')[0]);
        assert.strictEqual(record.Auth.Sasl.Password, 'secret');
    });

    it('should answer NoSuchDestination for a deleted destination', async () => {
        const name = testName('record-deleted');
        assert.ifError((await createDestination(name, saslSslBody)).err);
        assert.ifError((await deleteDestination(name)).err);
        assertError(
            await recordRequest({ queryObj: { accountId, name }, credentials: readers.reader }),
            'NoSuchDestination',
            404,
        );
    });

    it('should answer the record of another account, named by accountId', async () => {
        const lisa = getCredentials('lisa');
        const lisaCredentials = { accessKey: lisa.accessKeyId, secretKey: lisa.secretAccessKey };
        assert.notStrictEqual(lisaCredentials.accessKey, authCredentials.accessKey, 'a second account is needed');
        const name = testName('record-other-account');
        assert.ifError((await createDestination(name, saslSslBody, lisaCredentials)).err);
        const own = await getDestination(name, lisaCredentials);
        assert.ifError(own.err);
        const [lisaAccountId] = elementValues(own.res.body, 'AccountId');
        assert.notStrictEqual(lisaAccountId, accountId);
        const { err, res } = await recordRequest({
            queryObj: { accountId: lisaAccountId, name },
            credentials: readers.reader,
        });
        assert.ifError(err);
        assert.strictEqual(res.statusCode, 200);
        const { record } = JSON.parse(res.body);
        assert.strictEqual(record.Name, name);
        assert.strictEqual(record.AccountId, lisaAccountId);
    });

    it('should answer InvalidURI to the same signed request on the S3 port', async () => {
        const name = testName('record-s3-port');
        assert.ifError((await createDestination(name, saslSslBody)).err);
        assertError(
            await recordRequest({
                queryObj: { accountId, name },
                credentials: readers.reader,
                port: 8000,
                jsonResponse: false,
            }),
            'InvalidURI',
            400,
        );
    });

    it('should answer AccessDenied to another user', async () => {
        const name = testName('record-other');
        assert.ifError((await createDestination(name, saslSslBody)).err);
        assertError(
            await recordRequest({ queryObj: { accountId, name }, credentials: readers.other }),
            'AccessDenied',
            403,
        );
    });

    it('should answer AccessDenied to an unsigned request', async () => {
        const name = testName('record-unsigned');
        assert.ifError((await createDestination(name, saslSslBody)).err);
        assertError(await recordRequest({ queryObj: { accountId, name } }), 'AccessDenied', 403);
    });

    it('should answer MethodNotAllowed to a POST', async () => {
        const name = testName('record-post');
        assertError(
            await recordRequest({
                method: 'POST',
                queryObj: { accountId, name },
                credentials: readers.reader,
            }),
            'MethodNotAllowed',
            405,
        );
    });

    it('should answer InvalidArgument to a short accountId', async () => {
        const name = testName('record-short-account');
        assertError(
            await recordRequest({
                queryObj: { accountId: '12345', name },
                credentials: readers.reader,
            }),
            'InvalidArgument',
            400,
        );
    });

    it('should answer the record of a name that needs URL encoding', async () => {
        const name = testName('a b+c');
        assert.ifError((await createDestination(name, saslSslBody)).err);
        const { err, res } = await recordRequest({ queryObj: { accountId, name }, credentials: readers.reader });
        assert.ifError(err);
        assert.strictEqual(res.statusCode, 200);
        assert.strictEqual(JSON.parse(res.body).record.Name, name);
    });
});
