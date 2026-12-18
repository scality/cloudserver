// Clients of the Object Lock suite, on the endpoint and profile of the other functional tests
// (S3 on $IP:8000, or AWS with AWS_ON_AIR=true):
// - sdk, the AWS SDK client, for setup and cleanup.
// - req(), a raw signed request. It sends the exact headers and body of a case (bad XML, no
//   Content-MD5, odd header values), which the SDK would refuse or fix.
const crypto = require('crypto');
const nodeFetch = require('node-fetch');
const xml2js = require('xml2js');
const { Sha256 } = require('@aws-crypto/sha256-js');
const { S3Client } = require('@aws-sdk/client-s3');
const { HttpRequest } = require('@aws-sdk/protocol-http');
const { SignatureV4 } = require('@aws-sdk/signature-v4');

const getConfig = require('../../aws-node-sdk/test/support/config');

const onAws = !!process.env.AWS_ON_AIR;
const config = getConfig('default', {
    // Send a checksum only when the API requires it, so each test controls the integrity headers.
    requestChecksumCalculation: 'WHEN_REQUIRED',
    responseChecksumValidation: 'WHEN_REQUIRED',
});
const { region } = config;
const endpoint = new URL(config.endpoint || `https://s3.${region}.amazonaws.com`);
const sdk = new S3Client({ ...config, endpoint: endpoint.origin, forcePathStyle: true });

const signer = new SignatureV4({
    service: 's3',
    region,
    credentials: config.credentials,
    sha256: Sha256,
    // buildPath() already encodes the key.
    uriEscapePath: false,
    applyChecksum: true,
});

// Connections to AWS sometimes hang for minutes. Give each attempt a deadline and retry on
// network errors only: an S3 error response is never retried.
const ATTEMPT_TIMEOUT_MS = 20000;
const ATTEMPTS = onAws ? 4 : 1;
const NO_ERROR = { code: null, message: null };

function md5(body) {
    return crypto.createHash('md5').update(body).digest('base64');
}

function sha256Hex(body) {
    return crypto.createHash('sha256').update(body).digest('hex');
}

function buildPath(bucket, key) {
    if (!bucket) {
        return '/';
    }
    if (key === undefined) {
        return `/${bucket}`;
    }
    const encodedKey = key.split('/').map(encodeURIComponent).join('/');
    return `/${bucket}/${encodedKey}`;
}

// Drop undefined values, so a caller can pass an optional header or parameter as is.
function definedStrings(values) {
    const out = {};
    for (const [name, value] of Object.entries(values)) {
        if (value !== undefined) {
            out[name] = String(value);
        }
    }
    return out;
}

function lowerCaseHeaders(headers) {
    const out = {};
    for (const [name, value] of Object.entries(definedStrings(headers))) {
        out[name.toLowerCase()] = value;
    }
    return out;
}

async function parseError(body) {
    try {
        const { Error: error } = await xml2js.parseStringPromise(body);
        return { code: error.Code[0], message: error.Message[0] };
    } catch {
        return NO_ERROR;
    }
}

async function sendOnce(params) {
    const { method, bucket, key, headers = {}, body = '', md5: addMd5 = true } = params;
    const path = buildPath(bucket, key);
    const query = definedStrings(params.query || {});
    const requestHeaders = { host: endpoint.host, ...lowerCaseHeaders(headers) };
    const needsMd5 = body.length > 0 && addMd5 && !requestHeaders['content-md5'];
    if (needsMd5) {
        requestHeaders['content-md5'] = md5(body);
    }
    requestHeaders['content-length'] = String(Buffer.byteLength(body));
    requestHeaders['x-amz-content-sha256'] = sha256Hex(body);

    const signed = await signer.sign(
        new HttpRequest({
            method,
            protocol: endpoint.protocol,
            hostname: endpoint.hostname,
            port: Number(endpoint.port) || undefined,
            path,
            query,
            headers: requestHeaders,
            body,
        }),
    );

    // Encode the query like the signer does: URLSearchParams would turn a space into '+'.
    const queryString = Object.entries(query)
        .map(([name, value]) => `${encodeURIComponent(name)}=${encodeURIComponent(value)}`)
        .join('&');
    const url = new URL(path, endpoint);
    url.search = queryString;
    const res = await nodeFetch(url.toString(), {
        method,
        headers: signed.headers,
        // node-fetch refuses a body on GET and HEAD, even an empty one.
        body: body.length > 0 ? body : undefined,
        // Return the S3 answer as is, like a 301 to the bucket's region.
        redirect: 'manual',
        timeout: ATTEMPT_TIMEOUT_MS,
    });
    const text = await res.text();
    let error = NO_ERROR;
    if (res.status >= 300) {
        error = await parseError(text);
    }
    return { status: res.status, headers: Object.fromEntries(res.headers.entries()), body: text, ...error };
}

/**
 * Send one signed request.
 * @param {object} params - request
 * @param {string} params.method - HTTP method
 * @param {string} [params.bucket] - bucket name
 * @param {string} [params.key] - object key
 * @param {object} [params.query] - query parameters, '' for a parameter without a value, undefined to skip it
 * @param {object} [params.headers] - request headers, undefined to skip one
 * @param {string|Buffer} [params.body] - request body
 * @param {boolean} [params.md5=true] - add Content-MD5 when there is a body and no Content-MD5 header
 * @returns {Promise<{status: number, headers: object, body: string, code: string|null, message: string|null}>}
 *   the response, with the error code and message when status >= 300
 */
async function req(params) {
    for (let attempt = 1; attempt < ATTEMPTS; attempt++) {
        try {
            return await sendOnce(params);
        } catch {
            // Network error: try again.
        }
    }
    return sendOnce(params);
}

module.exports = { sdk, req, md5, onAws };
