const assert = require('assert');
const { spawn } = require('child_process');
const { once } = require('events');
const fs = require('fs');
const http = require('http');
const net = require('net');
const os = require('os');
const path = require('path');
const readline = require('readline');
const { setTimeout: sleep } = require('timers/promises');
const { Sha256 } = require('@aws-crypto/sha256-js');
const { HttpRequest } = require('@aws-sdk/protocol-http');
const { SignatureV4 } = require('@aws-sdk/signature-v4');

/*
 * Each test starts its own cloudserver, as it needs to stop it. It runs with
 * in-memory backends on random ports, and does not need any other service.
 *
 * Run with: yarn ft_shutdown
 */

const repoRoot = path.join(__dirname, '../../..');

const signer = new SignatureV4({
    credentials: { accessKeyId: 'accessKey1', secretAccessKey: 'verySecretKey1' },
    region: 'us-east-1',
    service: 's3',
    sha256: Sha256,
});

// Ports are picked below the range used for outgoing connections, which could
// otherwise take the port before cloudserver binds it.
async function getFreePort(exclude = []) {
    for (;;) {
        const port = 20000 + Math.floor(Math.random() * 10000);
        if (exclude.includes(port)) {
            continue;
        }
        const server = net.createServer().listen(port);
        try {
            await once(server, 'listening');
        } catch {
            continue;
        }
        server.close();
        await once(server, 'close');
        return port;
    }
}

function request({ port, path: reqPath = '/', headers = {}, timeout = 0 }) {
    return new Promise((resolve, reject) => {
        const req = http.get({ host: '127.0.0.1', port, path: reqPath, headers, agent: false, timeout });
        req.on('timeout', () => req.destroy(Object.assign(new Error('request timeout'), { code: 'ETIMEDOUT' })));
        req.on('error', reject);
        req.on('response', res => {
            let body = '';
            res.on('data', chunk => {
                body += chunk;
            });
            res.on('end', () => resolve({ status: res.statusCode, connection: res.headers.connection, body }));
        });
    });
}

async function signedHeaders(port, method, reqPath, headers = {}) {
    const signed = await signer.sign(
        new HttpRequest({
            method,
            protocol: 'http:',
            hostname: '127.0.0.1',
            port,
            path: reqPath,
            headers: { 'host': `127.0.0.1:${port}`, 'x-amz-content-sha256': 'UNSIGNED-PAYLOAD', ...headers },
        }),
    );
    return signed.headers;
}

// A connection made just as the server stops listening may fail in various
// ways, or hang until the process exits: only a refused connection tells that
// the server is no longer listening.
async function waitUntilRefused(port) {
    for (;;) {
        try {
            await request({ port, timeout: 1000 });
        } catch (err) {
            if (err.code === 'ECONNREFUSED') {
                return;
            }
        }
        await sleep(20);
    }
}

class Server {
    constructor({ clusters = 1, shutdown = {} } = {}) {
        this.clusters = clusters;
        this.shutdown = shutdown;
        this.logs = [];
        this.output = [];
    }

    async start() {
        this.dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cloudserver-shutdown-'));
        this.accessLogFile = path.join(this.dir, 'server-access.log');
        this.port = await getFreePort();
        this.metricsPort = await getFreePort([this.port]);

        const config = JSON.parse(fs.readFileSync(path.join(repoRoot, 'config.json'), 'utf8'));
        Object.assign(config, {
            port: this.port,
            metricsPort: this.metricsPort,
            clusters: this.clusters,
            shutdown: this.shutdown,
        });
        config.serverAccessLogs = { ...config.serverAccessLogs, mode: 'ENABLED', outputFile: this.accessLogFile };
        const configFile = path.join(this.dir, 'config.json');
        fs.writeFileSync(configFile, JSON.stringify(config));

        // Drop the settings meant for the CI's own cloudserver. S3BACKEND=mem
        // would also force a single process, so set each backend instead.
        const env = Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith('S3') && k !== 'CI'));
        Object.assign(env, {
            S3DATA: 'mem',
            S3METADATA: 'mem',
            S3VAULT: 'mem',
            S3KMS: 'mem',
            S3_CONFIG_FILE: configFile,
        });

        this.process = spawn(process.execPath, ['index.js'], { cwd: repoRoot, env });
        this.exited = new Promise(resolve => this.process.on('exit', (code, signal) => resolve({ code, signal })));
        for (const stream of [this.process.stdout, this.process.stderr]) {
            readline.createInterface({ input: stream }).on('line', line => {
                this.output.push(line);
                try {
                    this.logs.push(JSON.parse(line));
                } catch {
                    // not a log entry
                }
            });
        }

        const started = entry => entry.message === 'server started';
        await this.waitForLog(entry => started(entry) && entry.serverPort === this.port, this.clusters);
        await this.waitForLog(entry => started(entry) && entry.serverPort === this.metricsPort);
    }

    async waitForLog(match, count = 1) {
        while (this.logs.filter(match).length < count) {
            if (this.process.exitCode !== null) {
                throw new Error('cloudserver exited');
            }
            await sleep(20);
        }
    }

    async stop() {
        if (this.process?.exitCode === null && this.process.signalCode === null) {
            this.process.kill('SIGKILL');
            await this.exited;
        }
        fs.rmSync(this.dir, { recursive: true, force: true });
    }

    accessLogs() {
        return fs
            .readFileSync(this.accessLogFile, 'utf8')
            .split('\n')
            .filter(line => line)
            .map(line => JSON.parse(line));
    }

    async waitForActiveRequests(count) {
        for (;;) {
            const { body } = await request({ port: this.metricsPort, path: '/metrics' });
            if (Number(/^s3_cloudserver_http_active_requests (\d+)$/m.exec(body)[1]) >= count) {
                return;
            }
            await sleep(20);
        }
    }

    /**
     * Create a bucket, sending the request body only when `finish()` is
     * called, so that the request stays in flight for as long as needed.
     * @param {string} bucket - bucket name
     * @return {Promise<object>} `response` (with `error` if it failed), and
     *   `finish()` to send the rest of the body
     */
    async slowCreateBucket(bucket) {
        const body =
            '<CreateBucketConfiguration><LocationConstraint>us-east-1</LocationConstraint></CreateBucketConfiguration>';
        const headers = await signedHeaders(this.port, 'PUT', `/${bucket}`, { 'content-length': `${body.length}` });
        const req = http.request({ host: '127.0.0.1', port: this.port, method: 'PUT', path: `/${bucket}`, headers });
        const response = new Promise(resolve => {
            req.on('error', error => resolve({ error }));
            req.on('response', res => {
                res.resume();
                res.on('end', () => resolve({ status: res.statusCode, connection: res.headers.connection }));
            });
        });
        req.write(body.slice(0, 10));
        await this.waitForActiveRequests(1);
        return { response, finish: () => req.end(body.slice(10)) };
    }
}

describe('cloudserver shutdown', () => {
    let server;

    afterEach(async function dumpOutputOnFailure() {
        if (this.currentTest.state === 'failed') {
            process.stderr.write(`cloudserver output:\n${server.output.slice(-30).join('\n')}\n`);
        }
        await server.stop();
    });

    it('should let requests in flight complete and log them before exiting', async () => {
        server = new Server();
        await server.start();
        const slow = await server.slowCreateBucket('in-flight');

        server.process.kill('SIGTERM');
        await waitUntilRefused(server.port);
        assert.strictEqual(server.process.exitCode, null, 'cloudserver exited with a request in flight');
        // metrics stay available until the requests in flight are done
        assert.strictEqual((await request({ port: server.metricsPort, path: '/live' })).status, 200);

        slow.finish();
        assert.deepStrictEqual(await slow.response, { status: 200, connection: 'close' });
        assert.deepStrictEqual(await server.exited, { code: 0, signal: null });
        const logged = server.accessLogs().find(entry => entry.bucketName === 'in-flight');
        assert.strictEqual(logged?.httpCode, 200);
    });

    it('should keep serving during the shutdown delay, while failing readiness checks', async () => {
        // The delay is long enough to never end during the test: the second
        // signal ends it.
        server = new Server({ shutdown: { delayMS: 600000 } });
        await server.start();
        const slow = await server.slowCreateBucket('in-flight');

        server.process.kill('SIGTERM');
        await server.waitForLog(entry => entry.message === 'server shutting down');
        assert.strictEqual((await request({ port: server.metricsPort, path: '/ready' })).status, 503);
        assert.strictEqual((await request({ port: server.metricsPort, path: '/live' })).status, 200);
        const res = await request({ port: server.port, headers: await signedHeaders(server.port, 'GET', '/') });
        assert.strictEqual(res.status, 200);
        assert.strictEqual(res.connection, 'close');
        slow.finish();
        assert.deepStrictEqual(await slow.response, { status: 200, connection: 'close' });
        assert.strictEqual(server.process.exitCode, null, 'cloudserver exited before the end of the delay');

        server.process.kill('SIGTERM');
        assert.deepStrictEqual(await server.exited, { code: 0, signal: null });
    });

    it('should stop right away on a second signal', async () => {
        server = new Server();
        await server.start();
        const slow = await server.slowCreateBucket('never-done');

        server.process.kill('SIGTERM');
        await waitUntilRefused(server.port);
        assert.strictEqual(server.process.exitCode, null, 'cloudserver exited with a request in flight');

        server.process.kill('SIGTERM');
        assert.strictEqual((await slow.response).error?.code, 'ECONNRESET');
        assert.deepStrictEqual(await server.exited, { code: 0, signal: null });
        assert(
            server.accessLogs().some(entry => entry.bucketName === 'never-done'),
            'the request cut is not logged',
        );
    });

    it('should drop requests still in flight once the shutdown timeout is reached', async () => {
        server = new Server({ shutdown: { timeoutMS: 1000 } });
        await server.start();
        const slow = await server.slowCreateBucket('never-done');

        server.process.kill('SIGTERM');
        assert.strictEqual((await slow.response).error?.code, 'ECONNRESET');
        assert.deepStrictEqual(await server.exited, { code: 0, signal: null });
        assert(
            server.accessLogs().some(entry => entry.bucketName === 'never-done'),
            'the request cut is not logged',
        );
        assert(server.logs.some(entry => entry.message === 'shutdown timeout reached, closing remaining connections'));
    });

    it('should let cluster workers drain before the primary exits', async () => {
        server = new Server({ clusters: 2 });
        await server.start();
        const slow = await server.slowCreateBucket('in-flight');

        server.process.kill('SIGTERM');
        await waitUntilRefused(server.port);
        assert.strictEqual(server.process.exitCode, null, 'cloudserver exited with a request in flight');

        slow.finish();
        assert.strictEqual((await slow.response).status, 200);
        assert.deepStrictEqual(await server.exited, { code: 0, signal: null });
        const stopped = server.logs.filter(entry => entry.message === 'server stopped');
        assert.strictEqual(stopped.length, 3);
        assert.strictEqual(stopped[2].pid, server.process.pid, 'the primary stopped before its workers');
        const logged = server.accessLogs().find(entry => entry.bucketName === 'in-flight');
        assert.strictEqual(logged?.httpCode, 200);
    });

    it('should force cluster workers to stop on a second signal', async () => {
        server = new Server({ clusters: 2 });
        await server.start();
        const slow = await server.slowCreateBucket('never-done');

        server.process.kill('SIGTERM');
        await waitUntilRefused(server.port);
        assert.strictEqual(server.process.exitCode, null, 'cloudserver exited with a request in flight');

        server.process.kill('SIGTERM');
        assert.strictEqual((await slow.response).error?.code, 'ECONNRESET');
        assert.deepStrictEqual(await server.exited, { code: 0, signal: null });
        assert(
            server.accessLogs().some(entry => entry.bucketName === 'never-done'),
            'the request cut is not logged',
        );
        const stopped = server.logs.filter(entry => entry.message === 'server stopped');
        assert.strictEqual(stopped.length, 3);
    });
});
