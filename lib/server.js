const http = require('http');
const https = require('https');
const cluster = require('cluster');
const { promisify } = require('util');
const { series } = require('async');
const arsenal = require('@scality/arsenal');
const { setServerHeader } = arsenal.s3routes.routesUtils;
const { RedisClient, StatsClient } = arsenal.metrics;
const monitoringClient = require('./utilities/monitoringHandler');
const tracing = require('@scality/arsenal/build/lib/tracing');

const logger = require('./utilities/logger');
const { internalHandlers } = require('./utilities/internalHandlers');
const { clientCheck, healthcheckHandler, setShuttingDown } = require('./utilities/healthcheckHandler');
const { config: _config, serverAccessLogsModes } = require('./Config');
const { blacklistedPrefixes } = require('../constants');
const api = require('./api/api');
const dataWrapper = require('./data/wrapper');
const kms = require('./kms/wrapper');
const locationStorageCheck = require('./api/apiUtils/object/locationStorageCheck');
const vault = require('./auth/vault');
const metadata = require('./metadata/wrapper');
const { startCleanupJob } = require('./api/apiUtils/rateLimit/cleanup');
const { startRefillJob, stopRefillJob } = require('./api/apiUtils/rateLimit/refillJob');

const HttpAgent = require('agentkeepalive');
const QuotaService = require('./utilization/instance');
const { logServerAccess, setServerAccessLogger, ServerAccessLogger } = require('./utilities/serverAccessLogger');
const { parseLC, MultipleBackendGateway } = arsenal.storage.data;
const websiteEndpoints = _config.websiteEndpoints;
let client = dataWrapper.client;
const implName = dataWrapper.implName;

setServerHeader(_config.serverHeader);

const SHUTDOWN_MESSAGE = 'cloudserver:shutdown';
const FORCE_STOP_MESSAGE = 'cloudserver:forceStop';

let allEndpoints;
function updateAllEndpoints() {
    allEndpoints = Object.keys(_config.restEndpoints);
}
_config.on('rest-endpoints-update', updateAllEndpoints);
updateAllEndpoints();
_config.on('location-constraints-update', () => {
    if (implName === 'multipleBackends') {
        const clients = parseLC(_config, vault);
        client = new MultipleBackendGateway(clients, metadata, locationStorageCheck);
    }
});

// redis client
let localCacheClient;
if (_config.localCache) {
    localCacheClient = new RedisClient(_config.localCache, logger);
}
// stats client
const STATS_INTERVAL = 5; // 5 seconds
const STATS_EXPIRY = 30; // 30 seconds
const statsClient = new StatsClient(localCacheClient, STATS_INTERVAL, STATS_EXPIRY);

class S3Server {
    /**
     * This represents our S3 connector.
     * @constructor
     * @param {Object} config - Configuration object
     * @param {Worker} [worker=null] - Track the worker when using cluster
     */
    constructor(config, worker) {
        this.config = config;
        this.worker = worker;
        this.cluster = config.isCluster;
        this.servers = [];
        this.metricsServers = [];
        this.inflightResponses = new Set();
        this.shuttingDown = false;
        http.globalAgent = new HttpAgent({
            keepAlive: true,
            freeSocketTimeout: arsenal.constants.httpClientFreeSocketTimeout,
        });

        const onSignal = signal => this.handleSignal(signal);
        process.on('SIGINT', onSignal);
        process.on('SIGHUP', onSignal);
        process.on('SIGQUIT', onSignal);
        process.on('SIGTERM', onSignal);
        process.on('SIGPIPE', () => {});
        if (worker) {
            process.on('message', message => {
                if (message === SHUTDOWN_MESSAGE) {
                    void this.cleanUp('primary');
                } else if (message === FORCE_STOP_MESSAGE) {
                    this.forceStop('primary');
                }
            });
        }
        // This will pick up exceptions up the stack
        process.on('uncaughtException', err => {
            // If just send the error object results in empty
            // object on server log.
            logger.fatal('caught error', {
                error: err.message,
                stack: err.stack,
                workerId: this.worker ? this.worker.id : undefined,
                workerPid: this.worker ? this.worker.process.pid : undefined,
            });
            void this.caughtExceptionShutdown();
        });
        this.started = false;
    }

    /**
     * Route requests on 'internal s3' port
     * Same as routeRequest, but ignoring user's bucket policy. This should be used only for
     * backbeat and other internal/system processes that must not be affected by user's bucket
     * policy.
     * Note that this is not a temporary measure: eventually this should be improved to better
     * identify and isolate internal/system calls vs user calls, so that "system" bucket policies
     * may be applied to system requests, and the existing "user" bucket policies apply only to
     * user requests.
     * @param {http.IncomingMessage} req - http request object
     * @param {http.ServerResponse} res - http response object
     * @returns {undefined}
     */
    internalRouteRequest(req, res) {
        req.isInternalServiceRequest = true; // eslint-disable-line no-param-reassign
        req.bypassUserBucketPolicies = true; // eslint-disable-line no-param-reassign
        return this.routeRequest(req, res);
    }

    /**
     * Route requests on 's3' port
     * @param {http.IncomingMessage} req - http request object
     * @param {http.ServerResponse} res - http response object
     * @returns {undefined}
     */
    routeRequest(req, res) {
        monitoringClient.httpActiveRequests.inc();
        const requestStartTime = process.hrtime.bigint();

        // Skip server access logs for heartbeat.
        const isLoggingEnabled =
            _config.serverAccessLogs &&
            (_config.serverAccessLogs.mode === serverAccessLogsModes.LOG_ONLY ||
                _config.serverAccessLogs.mode === serverAccessLogsModes.ENABLED);
        const isInternalRoute = req.url.startsWith('/_');
        const isBackbeatRoute = req.url.startsWith('/_/backbeat/');
        if (isLoggingEnabled && (!isInternalRoute || isBackbeatRoute)) {
            // eslint-disable-next-line no-param-reassign
            req.serverAccessLog = {
                enabled: false,
                startTime: requestStartTime,
                startTimeUnixMS: Date.now(),
            };

            // eslint-disable-next-line no-param-reassign
            res.serverAccessLog = {};

            res.on('finish', () => {
                // eslint-disable-next-line no-param-reassign
                req.serverAccessLog.onFinishEndTime = process.hrtime.bigint();
            });
        }

        // disable nagle algorithm
        req.socket.setNoDelay();
        res.on('close', () => {
            // this is tested by retrieveData
            // eslint-disable-next-line no-param-reassign
            res.isclosed = true;
        });

        if (this.shuttingDown) {
            res.setHeader('Connection', 'close');
        }
        this.inflightResponses.add(res);
        res.on('close', () => this.inflightResponses.delete(res));

        const monitorEndOfRequest = () => {
            if (req.serverAccessLog) {
                // eslint-disable-next-line no-param-reassign
                req.serverAccessLog.onCloseEndTime = process.hrtime.bigint();
                logServerAccess(req, res);
            }

            const responseTimeInNs = Number(process.hrtime.bigint() - requestStartTime);
            const labels = {
                method: req.method,
                code: res.statusCode,
            };
            if (req.apiMethod) {
                labels.action = req.apiMethod;
            }
            monitoringClient.httpRequestsTotal.labels(labels).inc();
            monitoringClient.httpRequestDurationSeconds.labels(labels).observe(responseTimeInNs / 1e9);
            monitoringClient.httpActiveRequests.dec();
        };
        res.on('close', monitorEndOfRequest);

        // use proxied hostname if needed
        if (req.headers['x-target-host']) {
            // eslint-disable-next-line no-param-reassign
            req.headers.host = req.headers['x-target-host'];
        }

        const params = {
            api,
            internalHandlers,
            statsClient,
            allEndpoints,
            websiteEndpoints,
            blacklistedPrefixes,
            dataRetrievalParams: {
                client,
                implName,
                config: this.config,
                kms,
                metadata,
                locStorageCheckFn: locationStorageCheck,
                vault,
            },
        };
        arsenal.s3routes.routes(req, res, params, logger, this.config);
    }

    /**
     * Route requests on 'admin' port
     * @param {http.IncomingMessage} req - http request object
     * @param {http.ServerResponse} res - http response object
     * @returns {undefined}
     */
    routeAdminRequest(req, res) {
        // use proxied hostname if needed
        if (req.headers['x-target-host']) {
            // eslint-disable-next-line no-param-reassign
            req.headers.host = req.headers['x-target-host'];
        }

        const clientInfo = {
            clientIP: req.socket.remoteAddress,
            clientPort: req.socket.remotePort,
            httpMethod: req.method,
            httpURL: req.url,
            endpoint: req.endpoint,
        };

        let reqUids = req.headers['x-scal-request-uids'];
        if (reqUids !== undefined && !(/*isValidReqUids*/ reqUids.length < 128)) {
            // simply ignore invalid id (any user can provide an
            // invalid request ID through a crafted header)
            reqUids = undefined;
        }
        const log =
            reqUids !== undefined ? logger.newRequestLoggerFromSerializedUids(reqUids) : logger.newRequestLogger();
        log.end().addDefaultFields(clientInfo);

        log.debug('received admin request', clientInfo);

        switch (req.url) {
            case '/live':
                healthcheckHandler(clientInfo.clientIP, req, res, log, statsClient, false);
                break;
            case '/ready':
                healthcheckHandler(clientInfo.clientIP, req, res, log, statsClient, true);
                break;

            default:
                monitoringClient.monitoringHandler(clientInfo.clientIP, req, res, log);
                break;
        }
    }

    /**
     * This starts the http server.
     * @param {http.RequestListener} listener - Callback to handle requests
     * @param {number} port - Port to listen on
     * @param {string | undefined} ipAddress - IpAddress to listen on
     * @param {http.Server[]} [servers=this.servers] - list to track the server in
     * @returns {undefined}
     */
    _startServer(listener, port, ipAddress, servers = this.servers) {
        // Todo: http.globalAgent.maxSockets, http.globalAgent.maxFreeSockets
        let server;
        if (this.config.https) {
            server = https.createServer({
                cert: this.config.https.cert,
                key: this.config.https.key,
                ca: this.config.https.ca,
                ciphers: arsenal.https.ciphers.ciphers,
                dhparam: arsenal.https.dhparam.dhparam,
                rejectUnauthorized: true,
            });
            logger.info('Https server configuration', {
                https: true,
            });
        } else {
            server = http.createServer();
            logger.info('Http server configuration', {
                https: false,
            });
        }

        // Starting NodeJS v18, the default timeout, when `undefined`, is
        // 5 minutes. We must set the value to zero to allow for long
        // upload durations.
        server.requestTimeout = 0; // disabling request timeout

        server.on('connection', socket => {
            socket.on('error', err => logger.info('request rejected', { error: err }));
        });

        // https://nodejs.org/dist/latest-v6.x/
        // docs/api/http.html#http_event_checkexpectation
        server.on('checkExpectation', listener);
        server.on('request', listener);
        server.on('checkContinue', listener);

        server.on('listening', () => {
            const addr = server.address() || {
                address: ipAddress || '[::]',
                port,
            };
            const { address } = addr;
            logger.info('server started', {
                address,
                port,
                pid: process.pid,
                serverIP: address,
                serverPort: port,
            });
        });

        if (ipAddress !== undefined) {
            server.listen(port, ipAddress);
        } else {
            server.listen(port);
        }

        servers.push(server);
    }

    /**
     * Stop the server gracefully:
     * - readiness checks fail and responses carry `Connection: close`, so that
     *   clients move to other instances,
     * - after `shutdown.delayMS`, stop listening and wait for in-flight requests
     *   (up to `shutdown.timeoutMS`, if set),
     * - then flush access logs and traces, and exit.
     * In cluster mode, the primary stops the workers and waits for them, while
     * still serving metrics.
     * @param {string} [signal] - signal which triggered the shutdown
     * @returns {Promise<undefined>} - never resolves, as the process exits
     */
    async cleanUp(signal) {
        if (this.shuttingDown) {
            logger.info('server already shutting down', { signal });
            return;
        }
        this.shuttingDown = true;
        setShuttingDown();

        const { delayMS = 0, timeoutMS = 0 } = this.config.shutdown || {};
        logger.info('server shutting down', {
            signal,
            delayMS,
            timeoutMS,
            inflightRequests: this.inflightResponses.size,
        });

        for (const res of this.inflightResponses) {
            if (!res.headersSent) {
                res.setHeader('Connection', 'close');
            }
        }

        try {
            if (this.cluster && !this.worker) {
                await this._stopWorkers();
            } else {
                await new Promise(resolve => {
                    const timer = setTimeout(resolve, delayMS);
                    this._endDelay = () => {
                        clearTimeout(timer);
                        resolve();
                    };
                });
                await this._closeServers(this.servers, timeoutMS);
                // The connections closed by the timeout or a second signal are
                // gone, but their responses only get closed, and logged, later.
                await Promise.all(
                    [...this.inflightResponses].map(res => new Promise(resolve => res.once('close', resolve))),
                );
            }
            await this._closeServers(this.metricsServers, 0);
        } finally {
            if (this.config.rateLimiting?.enabled) {
                stopRefillJob(logger);
            }
            try {
                await this.serverAccessLogger?.close();
                await tracing.close();
            } finally {
                logger.info('server stopped');
                process.exit(0);
            }
        }
    }

    /**
     * Stop on the first signal, and stop right away on the next one.
     * Cluster workers ignore signals: they may get the same ones as the
     * primary (e.g. Ctrl-C in a terminal), which tells them when to stop.
     * @param {string} signal - signal received
     * @returns {undefined}
     */
    handleSignal(signal) {
        if (this.worker) {
            return;
        }
        if (this.shuttingDown) {
            this.forceStop(signal);
        } else {
            void this.cleanUp(signal);
        }
    }

    /**
     * Stop right away, on a second signal: skip the shutdown delay and close
     * the connections still open, then exit as usual.
     * @param {string} [signal] - signal which triggered the forced stop
     * @returns {undefined}
     */
    forceStop(signal) {
        if (!this.shuttingDown) {
            void this.cleanUp(signal);
        }
        logger.warn('server forced to stop', { signal });
        this.forced = true;
        this._endDelay?.();
        if (this.cluster && !this.worker) {
            this._sendToWorkers(FORCE_STOP_MESSAGE);
        }
        [...this.servers, ...this.metricsServers].forEach(server => server.closeAllConnections());
    }

    async _closeServers(servers, timeoutMS) {
        const closed = Promise.all(servers.map(server => promisify(server.close.bind(server))()));
        if (this.forced) {
            servers.forEach(server => server.closeAllConnections());
        }
        let timer;
        if (timeoutMS > 0) {
            timer = setTimeout(() => {
                logger.warn('shutdown timeout reached, closing remaining connections', { timeoutMS });
                servers.forEach(server => server.closeAllConnections());
            }, timeoutMS);
        }
        try {
            await closed;
        } finally {
            clearTimeout(timer);
        }
    }

    _sendToWorkers(message) {
        Object.values(cluster.workers)
            .filter(worker => worker.isConnected())
            .forEach(worker => worker.send(message));
    }

    async _stopWorkers() {
        const workers = Object.values(cluster.workers).filter(worker => !worker.isDead());
        // A worker dying meanwhile emits an error (e.g. on the message sent
        // to it), but it still exits: only its exit tells it is done.
        const exited = Promise.all(
            workers.map(
                worker =>
                    new Promise(resolve => {
                        worker.on('error', err =>
                            logger.warn('error on worker while stopping', { workerId: worker.id, error: err.message }),
                        );
                        worker.once('exit', resolve);
                    }),
            ),
        );
        this._sendToWorkers(SHUTDOWN_MESSAGE);
        await exited;
    }

    async caughtExceptionShutdown() {
        if (!this.cluster) {
            try {
                await tracing.close();
            } finally {
                process.exit(1);
            }
            return;
        }
        logger.error('shutdown of worker due to exception', {
            workerId: this.worker ? this.worker.id : undefined,
            workerPid: this.worker ? this.worker.process.pid : undefined,
        });
        if (this.worker) {
            try {
                await tracing.close();
            } finally {
                // Will close all servers, cause disconnect event on primary and kill
                // worker process with 'SIGTERM'.
                this.worker.kill();
            }
        }
    }

    startServer(listenOn, port, routeRequest, servers = this.servers) {
        if (listenOn.length > 0) {
            listenOn.forEach(item => {
                this._startServer(routeRequest.bind(this), item.port, item.ip, servers);
            });
        } else if (port) {
            this._startServer(routeRequest.bind(this), port, undefined, servers);
        }
    }

    initiateStartup(log) {
        series([next => metadata.setup(next), next => clientCheck(true, log, next)], (err, results) => {
            if (err) {
                log.warn('initial health check failed, delaying startup', {
                    error: err,
                    healthStatus: results,
                });
                setTimeout(() => this.initiateStartup(log), 2000);
                return;
            }
            log.debug('initial health check succeeded');
            if (this.started) {
                return;
            }

            // Start rate limit background job
            if (this.config.rateLimiting?.enabled) {
                startCleanupJob(logger);
                // Start token refill job for token reservation system
                startRefillJob(logger);
            }

            // Start API server(s)
            this.startServer(this.config.listenOn, this.config.port, this.routeRequest);

            // Start internal API server(s)
            this.startServer(this.config.internalListenOn, this.config.internalPort, this.internalRouteRequest);

            // Start metrics server(s) only if not cluster mode worker
            if (!this.cluster && !this.worker) {
                this.startServer(
                    this.config.metricsListenOn,
                    this.config.metricsPort,
                    this.routeAdminRequest,
                    this.metricsServers,
                );
            }

            // Start quota service health checks
            if (QuotaService.enabled) {
                QuotaService?.setup(log);
            }

            logger.info('integrityChecks config', { config: _config.integrityChecks });
            if (!_config.integrityChecks.enabled) {
                logger.warn('x-amz-checksum-* digests are disabled: not computed, not validated, and not stored');
            }

            try {
                logger.info('ServerAccessLogger config', { config: _config.serverAccessLogs });
                if (
                    _config.serverAccessLogs.mode === serverAccessLogsModes.LOG_ONLY ||
                    _config.serverAccessLogs.mode === serverAccessLogsModes.ENABLED
                ) {
                    this.serverAccessLogger = new ServerAccessLogger(
                        _config.serverAccessLogs.outputFile,
                        _config.serverAccessLogs.highWaterMarkBytes,
                        _config.serverAccessLogs.retryReopenDelayMS,
                        _config.serverAccessLogs.checkFileRotationIntervalMS,
                    );
                    setServerAccessLogger(this.serverAccessLogger);
                    logger.info('ServerAccessLogger enabled');
                } else {
                    logger.info('ServerAccessLogger disabled');
                }
            } catch (error) {
                logger.error('ServerAccessLogger creation error', error);
            }

            this.started = true;
        });
    }
}

function main() {
    const workers = _config.clusters;
    if (!_config.isCluster) {
        process.env.REPORT_TOKEN = _config.reportToken;
        const server = new S3Server(_config);
        server.initiateStartup(logger.newRequestLogger());
    }
    if (_config.isCluster && cluster.isPrimary) {
        const metricServer = new S3Server(_config);
        for (let n = 0; n < workers; n++) {
            const worker = cluster.fork();
            logger.info('new worker forked', {
                workerId: worker.id,
                workerPid: worker.process.pid,
            });
        }
        setInterval(() => {
            if (metricServer.shuttingDown) {
                return;
            }
            const len = Object.keys(cluster.workers).length;
            if (len < workers) {
                for (let i = len; i < workers; i++) {
                    const newWorker = cluster.fork();
                    logger.info('new worker forked', {
                        workerId: newWorker.id,
                        workerPid: newWorker.process.pid,
                    });
                }
            }
        }, 1000);
        cluster.on('disconnect', worker => {
            logger.error('worker disconnected. making sure exits', {
                workerId: worker.id,
                workerPid: worker.process.pid,
            });
            setTimeout(() => {
                if (!worker.isDead() && !worker.exitedAfterDisconnect) {
                    logger.error('worker not exiting. killing it', {
                        workerId: worker.id,
                        workerPid: worker.pid,
                    });
                    worker.process.kill('SIGKILL');
                }
            }, 2000);
        });
        cluster.on('exit', worker => {
            logger.error('worker exited.', {
                workerId: worker.id,
                workerPid: worker.process.pid,
            });
        });

        metricServer.startServer(
            _config.metricsListenOn,
            _config.metricsPort,
            metricServer.routeAdminRequest,
            metricServer.metricsServers,
        );
    }
    if (_config.isCluster && cluster.isWorker) {
        const server = new S3Server(_config, cluster.worker);
        server.initiateStartup(logger.newRequestLogger());
    }

    // Avoid default metrics on cluster primary as it only aggregate workers
    if (!_config.isCluster || cluster.isWorker) {
        monitoringClient.collectDefaultMetrics({ timeout: 5000 });
    }
}

module.exports = main;
module.exports.S3Server = S3Server;
