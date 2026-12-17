const assert = require('assert');
const sinon = require('sinon');

const { isHealthy, setShuttingDown, healthcheckHandler } = require('../../../lib/utilities/healthcheckHandler');
const metadata = require('../../../lib/metadata/wrapper');
const logger = require('../../../lib/utilities/logger');

describe('isHealthy function for setHealthCheckResponse', () => {
    afterEach(() => setShuttingDown(false));

    it('should return true', () => {
        const returnBool = isHealthy();
        assert.strictEqual(returnBool, true);
    });

    it('should return false when shutting down', () => {
        setShuttingDown();
        assert.strictEqual(isHealthy(), false);
    });
});

describe('healthcheckHandler while shutting down', () => {
    const statsClient = { getStats: (log, name, cb) => cb(null, {}) };

    const check = (url, deep) =>
        new Promise(resolve => {
            const res = {
                writeHead: sinon.stub(),
                write: sinon.stub(),
                end: cb => {
                    resolve(res.writeHead.firstCall.args[0]);
                    return cb();
                },
            };
            const req = { method: 'GET', url };
            healthcheckHandler('127.0.0.1', req, res, logger.newRequestLogger(), statsClient, deep);
        });

    beforeEach(() => {
        sinon.stub(metadata, 'checkHealth').callsFake((log, cb) => cb(null, {}));
        setShuttingDown();
    });

    afterEach(() => {
        setShuttingDown(false);
        sinon.restore();
    });

    it('should fail readiness checks with 503', async () => {
        assert.strictEqual(await check('/ready', true), 503);
        assert.strictEqual(await check('/_/healthcheck', false), 503);
        assert.strictEqual(await check('/_/healthcheck/deep', true), 503);
    });

    it('should keep liveness checks successful', async () => {
        assert.strictEqual(await check('/live', false), 200);
    });
});
