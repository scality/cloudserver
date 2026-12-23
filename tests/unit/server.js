'use strict';

const assert = require('assert');
const sinon = require('sinon');
const cluster = require('cluster');
const { EventEmitter, once } = require('events');
const http = require('http');
const https = require('https');
const arsenal = require('@scality/arsenal');
const uuid = require('uuid');
const logger = require('../../lib/utilities/logger');
const { config: defaultConfig } = require('../../lib/Config');
const tracing = require('@scality/arsenal/build/lib/tracing');
const { S3Server } = require('../../lib/server');
const { startRefillJob } = require('../../lib/api/apiUtils/rateLimit/refillJob');
const { isHealthy, setShuttingDown } = require('../../lib/utilities/healthcheckHandler');

describe('S3Server', () => {
    let server;
    let startServerStub;
    let log;
    let config;

    beforeEach(() => {
        log = logger.newRequestLogger();

        config = {
            ...defaultConfig,
            port: undefined,
            listenOn: [],
            internalPort: undefined,
            internalListenOn: [],
            metricsListenOn: [],
            metricsPort: 8002,
        };
        server = new S3Server(config);

        // Stub the _startServer method to verify it's called correctly
        startServerStub = sinon.stub(server, '_startServer');
    });

    afterEach(() => {
        sinon.restore();
    });

    const waitReady = () =>
        new Promise(resolve => {
            const interval = setInterval(() => {
                if (server.started) {
                    clearInterval(interval);
                    resolve();
                }
            }, 100);
        });

    describe('initiateStartup', () => {
        beforeEach(() => {
            sinon.stub(server, 'routeRequest');
            sinon.stub(server, 'internalRouteRequest');
            sinon.stub(server, 'routeAdminRequest');
        });

        // `sinon` matcher to match when the callback argument actually invokes the expected
        // function
        const wrapperFor = expected =>
            sinon.match(actual => {
                const req = uuid.v4();
                const res = uuid.v4();
                actual(req, res);
                return expected.calledWith(req, res);
            });

        it('should start API server with default port if no listenOn is provided', async () => {
            config.port = 8000;

            server.initiateStartup(log);

            await waitReady();

            assert.strictEqual(startServerStub.callCount, 2);
            assert(startServerStub.calledWith(wrapperFor(server.routeRequest), 8000));
            assert(startServerStub.calledWith(wrapperFor(server.routeAdminRequest)));
        });

        it('should start API servers from listenOn array', async () => {
            config.listenOn = [
                { port: 8000, ip: '127.0.0.1' },
                { port: 8001, ip: '0.0.0.0' },
            ];
            config.port = 9999; // Should be ignored since listenOn is provided

            server.initiateStartup(log);

            await waitReady();

            assert.strictEqual(startServerStub.callCount, 3);
            assert(startServerStub.calledWith(wrapperFor(server.routeRequest), 8000, '127.0.0.1'));
            assert(startServerStub.calledWith(wrapperFor(server.routeRequest), 8001, '0.0.0.0'));
            assert(startServerStub.calledWith(wrapperFor(server.routeAdminRequest)));
            assert.strictEqual(startServerStub.neverCalledWith(sinon.any, 9999), true);
        });

        it('should start internal API server with internalPort if no internalListenOn is provided', async () => {
            config.internalPort = 9000;

            server.initiateStartup(log);

            await waitReady();

            assert.strictEqual(startServerStub.callCount, 2);
            assert(startServerStub.calledWith(wrapperFor(server.internalRouteRequest), 9000));
        });

        it('should start internal API servers from internalListenOn array', async () => {
            config.internalListenOn = [
                { port: 9000, ip: '127.0.0.1' },
                { port: 9001, ip: '0.0.0.0' },
            ];
            config.internalPort = 9999; // Should be ignored since internalListenOn is provided

            server.initiateStartup(log);

            await waitReady();

            assert.strictEqual(startServerStub.callCount, 3);
            assert(startServerStub.calledWith(wrapperFor(server.internalRouteRequest), 9000, '127.0.0.1'));
            assert(startServerStub.calledWith(wrapperFor(server.internalRouteRequest), 9001, '0.0.0.0'));
            assert(startServerStub.calledWith(wrapperFor(server.routeAdminRequest)));
            assert.strictEqual(startServerStub.neverCalledWith(sinon.any, 9999), true);
        });

        it('should start metrics server with metricsPort if no metricsListenOn is provided', async () => {
            config.metricsPort = 8012;

            server.initiateStartup(log);

            await waitReady();

            assert.strictEqual(startServerStub.callCount, 1);
            assert(startServerStub.calledWith(wrapperFor(server.routeAdminRequest), 8012));
        });

        it('should start metrics servers from metricsListenOn array', async () => {
            config.metricsListenOn = [
                { port: 8002, ip: '127.0.0.1' },
                { port: 8003, ip: '0.0.0.0' },
            ];
            config.metricsPort = 9999; // Should be ignored since metricsListenOn is provided

            server.initiateStartup(log);

            await waitReady();

            assert.strictEqual(startServerStub.callCount, 2);
            assert(startServerStub.calledWith(wrapperFor(server.routeAdminRequest), 8002, '127.0.0.1'));
            assert(startServerStub.calledWith(wrapperFor(server.routeAdminRequest), 8003, '0.0.0.0'));
            assert.strictEqual(startServerStub.neverCalledWith(server.any, 9999), true);
        });

        it('should start all servers with the correct parameters', async () => {
            config.port = 8000;
            config.internalPort = 9000;
            config.metricsPort = 8002;

            server.initiateStartup(log);

            await waitReady();

            assert.strictEqual(startServerStub.callCount, 3);
            assert(startServerStub.calledWith(wrapperFor(server.routeRequest), 8000));
            assert(startServerStub.calledWith(wrapperFor(server.internalRouteRequest), 9000));
            assert(startServerStub.calledWith(wrapperFor(server.routeAdminRequest), 8002));
        });
    });

    describe('internalRouteRequest', () => {
        const resp = {
            on: () => {},
            setHeader: () => {},
            writeHead: () => {},
            end: () => {},
        };

        let req;

        beforeEach(() => {
            req = {
                headers: {},
                socket: {
                    setNoDelay: () => {},
                },
                url: 'http://localhost:8000',
            };
        });

        afterEach(() => {
            sinon.restore();
        });

        it('should bypass bucket policy for internal requests', () => {
            const routesMock = sinon.stub().callsFake(req => {
                assert(req.bypassUserBucketPolicies);
            });
            sinon.stub(arsenal.s3routes, 'routes').value(routesMock);

            server.internalRouteRequest(req, resp);
            sinon.assert.calledOnce(routesMock);
        });

        it('should bypass bucket policy for routes requests', () => {
            const routesMock = sinon.stub().callsFake(req => {
                assert(!req.bypassUserBucketPolicies);
            });
            sinon.stub(arsenal.s3routes, 'routes').value(routesMock);

            server.routeRequest(req, resp);
            sinon.assert.calledOnce(routesMock);
        });
    });
});

describe('S3Server request timeout', () => {
    let sandbox;
    let mockServer;

    beforeEach(() => {
        sandbox = sinon.createSandbox();

        // Create a mock server to capture the requestTimeout setting
        mockServer = {
            requestTimeout: null,
            on: sandbox.stub(),
            listen: sandbox.stub(),
            address: sandbox.stub().returns({ address: '127.0.0.1', port: 8000 }),
        };

        // Mock server creation to return our mock
        sandbox.stub(http, 'createServer').returns(mockServer);
        sandbox.stub(https, 'createServer').returns(mockServer);
    });

    afterEach(() => {
        sandbox.restore();
    });

    it('should set server.requestTimeout to 0 when starting server', () => {
        const server = new S3Server({
            ...defaultConfig,
            https: false,
        });

        // Call _startServer which should set requestTimeout = 0
        server._startServer(() => {}, 8000, '127.0.0.1');

        // Verify that requestTimeout was set to 0
        assert.strictEqual(mockServer.requestTimeout, 0);
    });
});

describe('S3Server shutdown', () => {
    let server;
    let tracingCloseStub;
    let exitStub;

    beforeEach(() => {
        server = new S3Server({
            ...defaultConfig,
            port: undefined,
            listenOn: [],
            internalPort: undefined,
            internalListenOn: [],
            metricsListenOn: [],
            metricsPort: 8002,
        });
        // S3Server.cleanUp iterates this.servers and closes each — empty
        // array makes the Promise.all in cleanUp resolve immediately.
        server.servers = [];
        // Avoid touching the rateLimiting refill-job teardown path.
        server.config = { ...server.config, rateLimiting: { enabled: false } };

        tracingCloseStub = sinon.stub(tracing, 'close').resolves();
        exitStub = sinon.stub(process, 'exit');
    });

    afterEach(() => {
        setShuttingDown(false);
        sinon.restore();
    });

    const fakeServer = () => ({ close: sinon.stub().yields(), closeAllConnections: sinon.stub() });

    // A cluster worker which exits once it gets the given message
    const makeWorker = ({ exitOn = 'cloudserver:shutdown' } = {}) => {
        const worker = new EventEmitter();
        worker.isDead = () => false;
        worker.isConnected = () => true;
        worker.send = sinon.stub().callsFake(message => {
            if (message === exitOn) {
                setImmediate(() => worker.emit('exit'));
            }
        });
        return worker;
    };

    it('should fail healthchecks on cleanUp', async () => {
        await server.cleanUp('SIGTERM');
        assert.strictEqual(isHealthy(), false);
    });

    it('should only shut down once', async () => {
        const apiServer = fakeServer();
        server.servers = [apiServer];
        await Promise.all([server.cleanUp('SIGTERM'), server.cleanUp('SIGINT')]);
        assert.strictEqual(apiServer.close.callCount, 1);
        assert.strictEqual(exitStub.callCount, 1);
    });

    it('should close API servers after the shutdown delay', async () => {
        const clock = sinon.useFakeTimers({ toFake: ['setTimeout'] });
        const apiServer = fakeServer();
        server.servers = [apiServer];
        server.config.shutdown = { delayMS: 5000, timeoutMS: 0 };

        const done = server.cleanUp('SIGTERM');
        await clock.tickAsync(4999);
        assert.strictEqual(apiServer.close.callCount, 0);
        await clock.tickAsync(1);
        await done;
        assert.strictEqual(apiServer.close.callCount, 1);
        assert.strictEqual(exitStub.callCount, 1);
    });

    it('should close remaining connections once the shutdown timeout is reached', async () => {
        const clock = sinon.useFakeTimers({ toFake: ['setTimeout'] });
        const apiServer = fakeServer();
        apiServer.close = sinon.stub();
        apiServer.closeAllConnections.callsFake(() => apiServer.close.yield());
        server.servers = [apiServer];
        server.config.shutdown = { delayMS: 0, timeoutMS: 10000 };

        const done = server.cleanUp('SIGTERM');
        await clock.tickAsync(9999);
        assert.strictEqual(apiServer.closeAllConnections.callCount, 0);
        await clock.tickAsync(1);
        await done;
        assert.strictEqual(apiServer.closeAllConnections.callCount, 1);
        assert.strictEqual(exitStub.callCount, 1);
    });

    it('should close metrics servers and flush access logs once API servers are closed', async () => {
        const apiServer = fakeServer();
        const metricsServer = fakeServer();
        const accessLoggerClose = sinon.stub().resolves();
        server.servers = [apiServer];
        server.metricsServers = [metricsServer];
        server.serverAccessLogger = { close: accessLoggerClose };

        await server.cleanUp('SIGTERM');
        sinon.assert.callOrder(apiServer.close, metricsServer.close, accessLoggerClose, tracingCloseStub, exitStub);
    });

    it('should wait for responses failing while stopping to close before flushing access logs', async () => {
        const accessLoggerClose = sinon.stub().resolves();
        server.serverAccessLogger = { close: accessLoggerClose };
        const res = new EventEmitter();
        res.headersSent = true;
        // handled by whoever wrote twice, as an unhandled error would crash
        res.on('error', () => {});
        const closed = sinon.spy();
        res.on('close', closed);
        server.inflightResponses.add(res);
        server.servers = [
            {
                close: cb => {
                    setImmediate(() => res.emit('error', new Error('write after end')));
                    setTimeout(() => res.emit('close'), 50);
                    cb();
                },
                closeAllConnections: sinon.stub(),
            },
        ];

        await server.cleanUp('SIGTERM');
        sinon.assert.callOrder(closed, accessLoggerClose, exitStub);
    });

    it('should keep refilling rate limit tokens until the requests in flight are done', async () => {
        startRefillJob(logger);
        const infoSpy = sinon.spy(logger, 'info');
        const apiServer = fakeServer();
        server.servers = [apiServer];
        server.config.rateLimiting = { enabled: true };

        await server.cleanUp('SIGTERM');
        const stopped = infoSpy.withArgs('stopped token refill job');
        sinon.assert.calledOnce(stopped);
        sinon.assert.callOrder(apiServer.close, stopped, exitStub);
    });

    it('should stop workers before closing metrics servers in cluster primary', async () => {
        const metricsServer = fakeServer();
        server.metricsServers = [metricsServer];
        server.cluster = true;
        server.worker = undefined;

        const workers = { 1: makeWorker(), 2: makeWorker() };
        sinon.stub(cluster, 'workers').value(workers);

        await server.cleanUp('SIGTERM');
        sinon.assert.calledOnceWithExactly(workers[1].send, 'cloudserver:shutdown');
        sinon.assert.calledOnceWithExactly(workers[2].send, 'cloudserver:shutdown');
        sinon.assert.callOrder(workers[1].send, metricsServer.close, exitStub);
        assert.strictEqual(exitStub.firstCall.args[0], 0);
    });

    it('should skip the delay and close remaining connections on a second signal', async () => {
        const clock = sinon.useFakeTimers({ toFake: ['setTimeout'] });
        const apiServer = fakeServer();
        apiServer.close = sinon.stub();
        apiServer.closeAllConnections.callsFake(() => apiServer.close.called && apiServer.close.yield());
        server.servers = [apiServer];
        server.config.shutdown = { delayMS: 60000, timeoutMS: 0 };

        const done = server.cleanUp('SIGTERM');
        await clock.tickAsync(1000);
        assert.strictEqual(apiServer.close.callCount, 0);
        server.forceStop('SIGTERM');
        await done;
        sinon.assert.callOrder(apiServer.close, apiServer.closeAllConnections);
        assert.strictEqual(exitStub.callCount, 1);
        assert.strictEqual(exitStub.firstCall.args[0], 0);
    });

    it('should wait for a worker failing while stopping to exit', async () => {
        const metricsServer = fakeServer();
        server.metricsServers = [metricsServer];
        server.cluster = true;
        server.worker = undefined;
        const failing = makeWorker();
        failing.send = sinon.stub().callsFake(() => {
            setImmediate(() => failing.emit('error', new Error('channel closed')));
            setTimeout(() => failing.emit('exit'), 50);
        });
        const exit = sinon.spy();
        failing.on('exit', exit);
        sinon.stub(cluster, 'workers').value({ 1: failing, 2: makeWorker() });

        await server.cleanUp('SIGTERM');
        sinon.assert.callOrder(exit, metricsServer.close, exitStub);
    });

    it('should force cluster workers to stop on a second signal', async () => {
        server.cluster = true;
        server.worker = undefined;
        const worker = makeWorker({ exitOn: 'cloudserver:forceStop' });
        sinon.stub(cluster, 'workers').value({ 1: worker });

        const done = server.cleanUp('SIGTERM');
        server.forceStop('SIGTERM');
        await done;
        assert.deepStrictEqual(worker.send.args, [['cloudserver:shutdown'], ['cloudserver:forceStop']]);
        assert.strictEqual(exitStub.callCount, 1);
    });

    it('should stop on a first signal and force the stop on the next one', () => {
        const cleanUp = sinon.stub(server, 'cleanUp').callsFake(() => {
            server.shuttingDown = true;
        });
        const forceStop = sinon.stub(server, 'forceStop');

        server.handleSignal('SIGTERM');
        sinon.assert.calledOnceWithExactly(cleanUp, 'SIGTERM');
        sinon.assert.notCalled(forceStop);
        server.handleSignal('SIGINT');
        sinon.assert.calledOnce(cleanUp);
        sinon.assert.calledOnceWithExactly(forceStop, 'SIGINT');
    });

    it('should make cluster workers ignore signals', () => {
        server.cluster = true;
        server.worker = { id: 1, process: { pid: 12345 } };
        const cleanUp = sinon.stub(server, 'cleanUp');
        const forceStop = sinon.stub(server, 'forceStop');

        server.handleSignal('SIGTERM');
        server.handleSignal('SIGTERM');
        sinon.assert.notCalled(cleanUp);
        sinon.assert.notCalled(forceStop);
    });

    it('should start a shutdown when a worker is forced to stop first', async () => {
        const apiServer = fakeServer();
        server.servers = [apiServer];

        server.forceStop('primary');
        await new Promise(resolve => setImmediate(resolve));
        assert.strictEqual(apiServer.close.callCount, 1);
        assert(apiServer.closeAllConnections.called);
        assert.strictEqual(exitStub.callCount, 1);
    });

    it('should flush OTEL via tracing.close before process.exit(0) on cleanUp', async () => {
        await server.cleanUp();
        sinon.assert.callOrder(tracingCloseStub, exitStub);
        assert.strictEqual(tracingCloseStub.callCount, 1);
        assert.strictEqual(exitStub.callCount, 1);
        assert.strictEqual(exitStub.firstCall.args[0], 0);
    });

    it('should flush OTEL on cleanUp even when a server.close errors', async () => {
        const erroringServer = {
            close(cb) {
                cb(new Error('socket already closed'));
            },
        };
        server.servers = [erroringServer];
        await assert.rejects(() => server.cleanUp(), /socket already closed/);
        assert.strictEqual(tracingCloseStub.callCount, 1);
        assert.strictEqual(exitStub.callCount, 1);
        assert.strictEqual(exitStub.firstCall.args[0], 0);
    });

    it('should still exit(0) on cleanUp even if tracing.close rejects', async () => {
        tracingCloseStub.rejects(new Error('flush failed'));
        await assert.rejects(() => server.cleanUp(), /flush failed/);
        assert.strictEqual(tracingCloseStub.callCount, 1);
        assert.strictEqual(exitStub.firstCall.args[0], 0);
    });

    it('should flush OTEL before process.exit(1) on caughtExceptionShutdown (non-cluster)', async () => {
        server.cluster = false;
        await server.caughtExceptionShutdown();
        sinon.assert.callOrder(tracingCloseStub, exitStub);
        assert.strictEqual(tracingCloseStub.callCount, 1);
        assert.strictEqual(exitStub.firstCall.args[0], 1);
    });

    it('should flush OTEL before worker.kill on caughtExceptionShutdown (cluster worker)', async () => {
        const killStub = sinon.stub();
        server.cluster = true;
        server.worker = { id: 1, process: { pid: 12345 }, kill: killStub };

        await server.caughtExceptionShutdown();

        sinon.assert.callOrder(tracingCloseStub, killStub);
        assert.strictEqual(tracingCloseStub.callCount, 1);
        assert.strictEqual(killStub.callCount, 1);
        // The non-cluster process.exit branch is skipped in this path.
        assert.strictEqual(exitStub.callCount, 0);
    });

    it('should flush OTEL before process.exit(1) on caughtExceptionShutdown (cluster primary)', async () => {
        server.cluster = true;
        server.worker = undefined;

        await server.caughtExceptionShutdown();

        sinon.assert.callOrder(tracingCloseStub, exitStub);
        assert.strictEqual(exitStub.firstCall.args[0], 1);
    });
});

describe('S3Server graceful drain', () => {
    let server;
    let port;
    let agent;
    let exitStub;
    let received;

    beforeEach(async () => {
        server = new S3Server({ ...defaultConfig, https: false, shutdown: { delayMS: 200, timeoutMS: 0 } });
        received = new EventEmitter();
        sinon.stub(arsenal.s3routes, 'routes').value((req, res) => {
            received.emit('request');
            setTimeout(() => res.end('ok'), Number(req.headers['x-delay'] || 0));
        });
        sinon.stub(tracing, 'close').resolves();
        exitStub = sinon.stub(process, 'exit');

        server._startServer(server.routeRequest.bind(server), 0, '127.0.0.1');
        await new Promise(resolve => server.servers[0].once('listening', resolve));
        ({ port } = server.servers[0].address());
        agent = new http.Agent({ keepAlive: true, maxSockets: 1 });
    });

    afterEach(() => {
        agent.destroy();
        server.servers.forEach(s => s.closeAllConnections());
        setShuttingDown(false);
        sinon.restore();
    });

    const get = (delay = 0) =>
        new Promise((resolve, reject) => {
            http.get({ port, agent, path: '/', headers: { 'x-delay': delay } }, res => {
                res.resume();
                res.on('end', () => resolve(res.headers.connection));
            }).on('error', reject);
        });

    it('should keep serving during the delay, closing connections after each response', async () => {
        const inflight = get(100);
        await once(received, 'request');
        const done = server.cleanUp('SIGTERM');

        assert.strictEqual(await inflight, 'close');
        assert.strictEqual(await get(), 'close');

        await done;
        assert.strictEqual(exitStub.callCount, 1);
        await assert.rejects(get(), { code: 'ECONNREFUSED' });
    });

    it('should not exit before in-flight requests are done', async () => {
        const inflight = get(500);
        await once(received, 'request');
        const done = server.cleanUp('SIGTERM');

        await new Promise(resolve => setTimeout(resolve, 300));
        assert.strictEqual(exitStub.callCount, 0);
        assert.strictEqual(await inflight, 'close');
        await done;
        assert.strictEqual(exitStub.callCount, 1);
    });
});
