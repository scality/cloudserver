const assert = require('assert');
const http = require('http');
const { Writable } = require('stream');
const { SignatureV4 } = require('@aws-sdk/signature-v4');
const { HttpRequest } = require('@aws-sdk/protocol-http');
const { Sha256 } = require('@aws-crypto/sha256-js');
const sinon = require('sinon');

const { config } = require('../../../lib/Config');
const { S3Server } = require('../../../lib/server');
const { bucketPut } = require('../../../lib/api/bucketPut');
const { client: dataClient } = require('../../../lib/data/wrapper');
const { cleanup, DummyRequestLogger, makeAuthInfo } = require('../helpers');
const DummyRequest = require('../DummyRequest');

const credentials = { accessKeyId: 'accessKey1', secretAccessKey: 'verySecretKey1' };
const bucketName = 'bucket-data-backend-error';
// Node closes an idle keep-alive socket keepAliveTimeout + 1s after a response.
const keepAliveTimeoutMs = 100;
const closeDeadlineMs = 5000;

// Fails like sproxydclient when its reused connection to sproxyd was closed:
// EPIPE once streaming has started, leaving the client body partially read.
function failingDataPut(stream, size, keyContext, reqUids, callback) {
    const sink = new Writable({
        write(data, encoding, done) {
            done(Object.assign(new Error('write EPIPE'), { code: 'EPIPE' }));
        },
    });
    sink.once('error', err => callback(err));
    stream.pipe(sink);
}

async function signedPutRequest(port, key, contentLength) {
    const signer = new SignatureV4({ credentials, region: 'us-east-1', service: 's3', sha256: Sha256 });
    const signed = await signer.sign(
        new HttpRequest({
            method: 'PUT',
            protocol: 'http:',
            hostname: '127.0.0.1',
            port,
            path: `/${bucketName}/${key}`,
            headers: {
                'host': `127.0.0.1:${port}`,
                'content-length': String(contentLength),
                'x-amz-content-sha256': 'UNSIGNED-PAYLOAD',
            },
        }),
    );
    return http.request({
        host: '127.0.0.1',
        port,
        method: signed.method,
        path: signed.path,
        headers: signed.headers,
        agent: false,
    });
}

describe('PutObject with a data backend error mid-upload', () => {
    let httpServer;
    let port;

    before(done => {
        cleanup();
        const s3Server = new S3Server(config);
        s3Server._startServer(s3Server.routeRequest.bind(s3Server), 0, '127.0.0.1');
        [httpServer] = s3Server.servers;
        httpServer.keepAliveTimeout = keepAliveTimeoutMs;
        httpServer.once('listening', () => {
            ({ port } = httpServer.address());
            const bucketPutRequest = new DummyRequest({
                bucketName,
                namespace: 'default',
                headers: { host: `${bucketName}.s3.amazonaws.com` },
                url: '/',
            });
            bucketPut(makeAuthInfo('accessKey1'), bucketPutRequest, new DummyRequestLogger(), done);
        });
    });

    beforeEach(() => sinon.stub(dataClient, 'put').callsFake(failingDataPut));

    afterEach(() => sinon.restore());

    after(done => {
        httpServer.closeAllConnections();
        httpServer.close(() => {
            cleanup();
            done();
        });
    });

    // Before node 22.18.0 / 24.3.0, body data parsed after the response cancels
    // the keep-alive timer and the connection is never closed (nodejs/node#58178).
    it('should close the connection after the error response, with the body partially sent', async () => {
        const req = await signedPutRequest(port, 'key', 1024 * 1024);
        let statusCode;
        req.on('response', res => {
            ({ statusCode } = res);
            res.resume();
        });
        req.on('error', () => {}); // EPIPE / ECONNRESET once the server closes
        const start = Date.now();
        req.write(Buffer.alloc(1024, 'a'));
        const deadline = setTimeout(() => req.destroy(), closeDeadlineMs);
        await new Promise(resolve => req.once('close', resolve));
        clearTimeout(deadline);

        assert(Date.now() - start < closeDeadlineMs, `connection still open after ${closeDeadlineMs}ms`);
        assert.strictEqual(statusCode, 500);
        assert(dataClient.put.calledOnce);
    });
});
