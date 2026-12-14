const assert = require('assert');
const sinon = require('sinon');
const { auth, errors } = require('@scality/arsenal');

const DummyRequest = require('../DummyRequest');
const { DummyRequestLogger } = require('../helpers');
const { config } = require('../../../lib/Config');
const constants = require('../../../constants');
const routeNotificationDestinationRecord = require('../../../lib/routes/routeNotificationDestinationRecord');
const recordStore = require('../../../lib/api/apiUtils/notificationDestination/recordStore');
const { accountId, makeIdentity, seed, useMemRecordStore } = require('../utils/notificationDestinationHelpers');

// The service user belongs to an account other than the account of the records,
// so that a route that read the account of the caller would fail.
const serviceUserAccountId = '111122223333';
const serviceUserArn = `arn:aws:iam::${serviceUserAccountId}:user/bnaas-record-reader`;
const serviceUser = makeIdentity(serviceUserArn, serviceUserAccountId);
const otherUser = makeIdentity('arn:aws:iam::123456789098:user/bnaas-record-other', 'AIDARECORDOTHER000000');
const sameNameUser = makeIdentity('arn:aws:iam::123456789098:user/bnaas-record-reader', 'AIDARECORDSAMENAME000');
const publicUser = new auth.AuthInfo({ canonicalID: constants.publicId });

const auditMessage = 'notification destination record read';
const name = 'orders';
const record = {
    Name: name,
    AccountId: accountId,
    Arn: `arn:aws:sns:us-east-1:${accountId}:${name}`,
    Type: 'kafka',
    Connection: { Brokers: ['broker:9092'], Topic: 'events', RequiredAcks: -1, CompressionType: 'none' },
    Auth: { Type: 'none' },
    CreatedAt: '2026-01-01T00:00:00.000Z',
    UpdatedAt: '2026-01-01T00:00:00.000Z',
};

const log = new DummyRequestLogger();

describe('routeNotificationDestinationRecord', () => {
    let stopStore;
    let response;
    let ended;
    let doAuthStub;
    let routedRequest;
    // The one stub of the config. A test changes its fields.
    let apiConfig;

    // Route one request, and resolve once the response ends.
    function route(url, { method = 'GET', internal = true } = {}) {
        const request = new DummyRequest({ method, url, headers: {} });
        routedRequest = request;
        if (internal) {
            request.isInternalServiceRequest = true;
        }
        routeNotificationDestinationRecord('127.0.0.1', request, response, log);
        return ended;
    }

    // The status of the answer, and its body parsed as JSON.
    function answer() {
        assert.strictEqual(response.writeHead.callCount, 1, 'expected one answer');
        return {
            status: response.writeHead.getCall(0).args[0],
            body: JSON.parse(response.end.getCall(0).args[0]),
        };
    }

    function auditLines() {
        return log.info.getCalls().filter(call => call.args[0] === auditMessage);
    }

    function signedAs(authInfo) {
        doAuthStub.callsFake((req, reqLog, cb) => cb(null, authInfo));
    }

    const query = (accountParam = accountId, nameParam = name) =>
        `/_/bnaas/destination?accountId=${accountParam}&name=${nameParam}`;

    beforeEach(() => {
        sinon.restore();
        stopStore = useMemRecordStore();
        apiConfig = { enabled: true, serviceUserArn };
        sinon.stub(config, 'notificationDestinationApi').value(apiConfig);
        sinon.spy(log, 'info');
        ended = new Promise(resolve => {
            response = {
                setHeader: sinon.stub(),
                writeHead: sinon.stub(),
                end: sinon.stub().callsFake((body, encoding, callback) => {
                    resolve();
                    callback();
                }),
            };
        });
        doAuthStub = sinon.stub(auth.server, 'doAuth');
        signedAs(serviceUser);
    });

    afterEach(() => {
        sinon.restore();
        stopStore();
    });

    it('should answer XML InvalidURI on the S3 port', async () => {
        await route(query(), { internal: false });
        assert.strictEqual(response.writeHead.getCall(0).args[0], 400);
        const body = response.end.getCall(0).args[0];
        assert.match(body, /^<\?xml/);
        assert.match(body, /<Code>InvalidURI<\/Code>/);
        assert.strictEqual(doAuthStub.callCount, 0);
    });

    it('should set apiMethod on the request', async () => {
        await route(query(), { internal: false });
        assert.strictEqual(routedRequest.apiMethod, 'routeNotificationDestinationRecord');
    });

    it('should answer InvalidURI for another path', async () => {
        await route('/_/bnaas/other');
        assert.strictEqual(response.writeHead.getCall(0).args[0], 400);
        assert.match(response.end.getCall(0).args[0], /<Code>InvalidURI<\/Code>/);
        assert.strictEqual(doAuthStub.callCount, 0);
    });

    it('should answer MethodNotAllowed for POST', async () => {
        await route(query(), { method: 'POST' });
        const { status, body } = answer();
        assert.strictEqual(status, 405);
        assert.strictEqual(body.code, 'MethodNotAllowed');
        assert.strictEqual(doAuthStub.callCount, 0);
    });

    it('should call doAuth with no request contexts', async () => {
        await seed(record, log);
        await route(query());
        assert.strictEqual(doAuthStub.callCount, 1);
        const [req, , , service, contexts] = doAuthStub.getCall(0).args;
        assert.strictEqual(req.query.name, name);
        assert.strictEqual(service, 's3');
        assert.strictEqual(contexts, null);
    });

    it('should answer the Vault error when doAuth fails', async () => {
        doAuthStub.callsFake((req, reqLog, cb) => cb(errors.InvalidAccessKeyId));
        await route(query());
        const { status, body } = answer();
        assert.strictEqual(status, 403);
        assert.strictEqual(body.code, 'InvalidAccessKeyId');
        assert.strictEqual(auditLines().length, 0);
    });

    [
        ['the public user', publicUser],
        ['another user', otherUser],
        ['a user of the same name in another account', sameNameUser],
    ].forEach(([who, authInfo]) => {
        it(`should answer AccessDenied to ${who}`, async () => {
            await seed(record, log);
            signedAs(authInfo);
            await route(query());
            const { status, body } = answer();
            assert.strictEqual(status, 403);
            assert.strictEqual(body.code, 'AccessDenied');
            assert.doesNotMatch(JSON.stringify(body), new RegExp(record.Arn));
        });
    });

    it('should answer AccessDenied to an unsigned request with the real doAuth', async () => {
        doAuthStub.restore();
        await seed(record, log);
        await route(query());
        const { status, body } = answer();
        assert.strictEqual(status, 403);
        assert.strictEqual(body.code, 'AccessDenied');
        const lines = auditLines();
        assert.strictEqual(lines.length, 1);
        assert.deepStrictEqual(lines[0].args[1], { identity: null, accountId, destination: name, httpCode: 403 });
    });

    it('should answer AccessDenied when serviceUserArn is unset', async () => {
        apiConfig.serviceUserArn = null;
        await route(query());
        const { status, body } = answer();
        assert.strictEqual(status, 403);
        assert.strictEqual(body.code, 'AccessDenied');
    });

    [
        ['missing', `/_/bnaas/destination?name=${name}`],
        ['empty', `/_/bnaas/destination?accountId=&name=${name}`],
        ['of 11 digits', query('12345678901')],
        ['with a letter', query('12345678901a')],
        ['repeated', `/_/bnaas/destination?accountId=${accountId}&accountId=${accountId}&name=${name}`],
    ].forEach(([what, url]) => {
        it(`should answer InvalidArgument for an accountId that is ${what}`, async () => {
            await route(url);
            const { status, body } = answer();
            assert.strictEqual(status, 400);
            assert.strictEqual(body.code, 'InvalidArgument');
            assert.strictEqual(body.message, 'The accountId must be a 12-digit AWS account ID.');
        });
    });

    [
        ['missing', `/_/bnaas/destination?accountId=${accountId}`],
        ['empty', `/_/bnaas/destination?accountId=${accountId}&name=`],
        ['repeated', `/_/bnaas/destination?accountId=${accountId}&name=a&name=b`],
    ].forEach(([what, url]) => {
        it(`should answer InvalidArgument for a name that is ${what}`, async () => {
            await route(url);
            const { status, body } = answer();
            assert.strictEqual(status, 400);
            assert.strictEqual(body.code, 'InvalidArgument');
            assert.strictEqual(body.message, 'A bucket notification destination name must be specified.');
            assert.strictEqual(auditLines().length, 1);
        });
    });

    it('should answer InvalidDestination for a bad name', async () => {
        await route(query(accountId, encodeURIComponent('a/b')));
        const { status, body } = answer();
        assert.strictEqual(status, 400);
        assert.strictEqual(body.code, 'InvalidDestination');
    });

    it('should answer 200 with the stored record', async () => {
        await seed(record, log);
        await route(query());
        const { status, body } = answer();
        assert.strictEqual(status, 200);
        assert.deepStrictEqual(body, { record });
        assert.strictEqual(response.writeHead.getCall(0).args[1]['Content-type'], 'application/json');
        const headers = response.setHeader.getCalls().map(call => call.args[0]);
        assert(headers.includes('x-amz-request-id'), 'expected x-amz-request-id');
        assert(headers.includes('x-amz-id-2'), 'expected x-amz-id-2');
    });

    it('should keep the record secret out of every log line but the trace', async () => {
        const secret = 's3cr3t-do-not-log';
        await seed({ ...record, Auth: { Type: 'sasl_ssl', Sasl: { Password: secret } } }, log);
        const methods = ['debug', 'info', 'warn', 'error', 'fatal', 'addDefaultFields'];
        const spies = methods.map(method => (log[method].restore ? log[method] : sinon.spy(log, method)));
        await route(query());
        assert.strictEqual(answer().status, 200);
        assert.match(response.end.getCall(0).args[0], new RegExp(secret));
        spies.forEach((spy, index) => {
            spy.getCalls().forEach(call => {
                assert.doesNotMatch(JSON.stringify(call.args), new RegExp(secret), `${methods[index]} got the secret`);
            });
        });
    });

    it('should answer 503 and write the audit line when the record store fails', async () => {
        sinon
            .stub(recordStore, 'getDestination')
            .callsFake((id, destination, reqLog, cb) => cb(errors.ServiceUnavailable));
        const error = sinon.spy(log, 'error');
        await route(query());
        const { status, body } = answer();
        assert.strictEqual(status, 503);
        assert.strictEqual(body.code, 'ServiceUnavailable');
        assert.strictEqual(error.callCount, 1);
        assert.strictEqual(error.getCall(0).args[0], 'could not read the destination record');
        assert.deepStrictEqual(error.getCall(0).args[1], {
            method: 'routeNotificationDestinationRecord',
            destinationName: name,
            accountId,
            error: errors.ServiceUnavailable,
        });
        const lines = auditLines();
        assert.strictEqual(lines.length, 1);
        assert.deepStrictEqual(lines[0].args[1], {
            identity: serviceUserArn,
            accountId,
            destination: name,
            httpCode: 503,
        });
    });

    it('should answer InternalError and log the error with no record when the route fails unexpectedly', async () => {
        await seed(record, log);
        const failing = makeIdentity(serviceUserArn, serviceUserAccountId);
        // getArn throws once the record is read, so the failure comes after
        // the read, whatever the number of getArn calls before it.
        let recordRead = false;
        sinon.stub(failing, 'getArn').callsFake(() => {
            if (recordRead) {
                throw new Error('unexpected failure');
            }
            return serviceUserArn;
        });
        const readRecord = recordStore.getDestination;
        sinon.stub(recordStore, 'getDestination').callsFake((id, destination, reqLog, cb) =>
            readRecord(id, destination, reqLog, (err, stored) => {
                recordRead = true;
                cb(err, stored);
            }),
        );
        signedAs(failing);
        const error = sinon.spy(log, 'error');
        await route(query());
        const { status, body } = answer();
        assert.strictEqual(status, 500);
        assert.strictEqual(body.code, 'InternalError');
        assert.strictEqual(error.callCount, 1);
        assert.doesNotMatch(JSON.stringify(error.getCall(0).args), new RegExp(record.Arn));
    });

    it('should not answer twice when the route fails after its answer started', async () => {
        await seed(record, log);
        let endCalled;
        ended = new Promise(resolve => {
            endCalled = resolve;
        });
        response.writeHead.callsFake(() => {
            response.headersSent = true;
        });
        response.end = sinon.stub().callsFake(() => {
            endCalled();
            throw new Error('socket closed');
        });
        const error = sinon.spy(log, 'error');
        await route(query());
        // Let the rejection handler of the route run. Arsenal's
        // responseJSONBody sends nothing once the headers are sent.
        await new Promise(setImmediate);
        assert.strictEqual(response.writeHead.callCount, 1);
        assert.strictEqual(response.end.callCount, 1);
        assert.strictEqual(error.callCount, 1);
        assert.strictEqual(error.getCall(0).args[0], 'unexpected error in the internal record route');
    });

    it('should answer NoSuchDestination when the record does not exist', async () => {
        const error = sinon.spy(log, 'error');
        await route(query());
        const { status, body } = answer();
        assert.strictEqual(status, 404);
        assert.strictEqual(body.code, 'NoSuchDestination');
        assert.strictEqual(error.callCount, 0);
    });

    it('should write one audit line', async () => {
        await seed(record, log);
        await route(query());
        const lines = auditLines();
        assert.strictEqual(lines.length, 1);
        assert.deepStrictEqual(lines[0].args[1], {
            identity: serviceUserArn,
            accountId,
            destination: name,
            httpCode: 200,
        });
    });

    it('should write one audit line for a refused caller', async () => {
        signedAs(otherUser);
        await route(query());
        const lines = auditLines();
        assert.strictEqual(lines.length, 1);
        assert.deepStrictEqual(lines[0].args[1], {
            identity: otherUser.getArn(),
            accountId,
            destination: name,
            httpCode: 403,
        });
    });

    it('should write one audit line for a repeated value', async () => {
        await route(`/_/bnaas/destination?accountId=${accountId}&accountId=${accountId}&name=${name}`);
        const lines = auditLines();
        assert.strictEqual(lines.length, 1);
        assert.deepStrictEqual(lines[0].args[1], {
            identity: serviceUserArn,
            accountId: null,
            destination: name,
            httpCode: 400,
        });
    });

    describe('registration', () => {
        const handlersPath = require.resolve('../../../lib/utilities/internalHandlers');
        let savedModule;

        // The internal handlers, built with the switch as given. The module
        // reads the config when it loads, so each call loads it again.
        function internalHandlersFor(enabled) {
            delete require.cache[handlersPath];
            apiConfig.enabled = enabled;
            return require(handlersPath).internalHandlers;
        }

        beforeEach(() => {
            savedModule = require.cache[handlersPath];
        });

        afterEach(() => {
            delete require.cache[handlersPath];
            if (savedModule) {
                require.cache[handlersPath] = savedModule;
            }
        });

        it('should register bnaas only while the switch is on', () => {
            assert.strictEqual(internalHandlersFor(false).bnaas, undefined);
            assert.strictEqual(internalHandlersFor(true).bnaas, routeNotificationDestinationRecord);
        });
    });
});
