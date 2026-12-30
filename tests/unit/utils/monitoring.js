const assert = require('assert');
const promclient = require('prom-client');
const sinon = require('sinon');

const monitoring = require('../../../lib/utilities/monitoringHandler');
const { config } = require('../../../lib/Config');

describe('Monitoring: endpoint', () => {
    const sandbox = sinon.createSandbox();
    const res = {
        writeHead(/* result, headers */) {
            return this;
        },
        write(/* body */) {
            return this;
        },
        end(/* body */) {},
    };
    monitoring.collectDefaultMetrics();

    beforeEach(() => {
        sandbox.spy(res);
        sandbox.spy(promclient.register, 'metrics');
    });

    afterEach(() => {
        sandbox.restore();
    });

    async function fetchMetrics(req, res) {
        await new Promise(resolve =>
            monitoring.monitoringHandler(
                null,
                req,
                {
                    ...res,
                    end: (...body) => {
                        res.end(...body);
                        resolve();
                    },
                },
                null,
            ),
        );
    }

    it('should return an error is method is not GET', async () => {
        await fetchMetrics({ method: 'PUT', url: '/metrics' }, res);
        assert(res.writeHead.calledOnceWith(405));
        assert(res.end.calledOnce);
    });

    it('should return an error is path is not /metrics', async () => {
        await fetchMetrics({ method: 'GET', url: '/foo' }, res);
        assert(res.writeHead.calledOnceWith(405));
        assert(res.end.calledOnce);
    });

    it('should return some metrics', async () => {
        await fetchMetrics({ method: 'GET', url: '/metrics' }, res);
        assert(res.writeHead.calledOnceWith(200));
        assert(res.end.calledOnce);

        // Check that some "system" metrics is present
        assert(res.end.args[0][0].includes('\nnodejs_active_handles_total '));
    });

    it('should have http duration histogram metrics', async () => {
        await fetchMetrics({ method: 'GET', url: '/metrics' }, res);
        assert(res.writeHead.calledOnceWith(200));
        assert(res.end.args[0][0].includes('\n# TYPE s3_cloudserver_http_request_duration_seconds histogram'));
    });

    it('should have http requests counter metrics', async () => {
        await fetchMetrics({ method: 'GET', url: '/metrics' }, res);
        assert(res.writeHead.calledOnceWith(200));
        assert(res.end.args[0][0].includes('\n# TYPE s3_cloudserver_http_requests_total counter'));
    });

    it('should have http active requests gauge metrics', async () => {
        await fetchMetrics({ method: 'GET', url: '/metrics' }, res);
        assert(res.writeHead.calledOnceWith(200));
        assert(res.end.args[0][0].includes('\n# TYPE s3_cloudserver_http_active_requests gauge'));
    });

    it('should have http requests size metrics', async () => {
        await fetchMetrics({ method: 'GET', url: '/metrics' }, res);
        assert(res.writeHead.calledOnceWith(200));
        assert(res.end.args[0][0].includes('\n# TYPE s3_cloudserver_http_request_size_bytes summary'));
    });

    it('should have http response size metrics', async () => {
        await fetchMetrics({ method: 'GET', url: '/metrics' }, res);
        assert(res.writeHead.calledOnceWith(200));
        assert(res.end.args[0][0].includes('\n# TYPE s3_cloudserver_http_response_size_bytes summary'));
    });

    function parseMetric(metrics, name, labels) {
        const labelsString = Object.entries(labels)
            .map(e => `${e[0]}="${e[1]}"`)
            .join(',');
        const metric = metrics.match(new RegExp(`^${name}{${labelsString}} (.*)$`, 'm'));
        return metric ? metric[1] : null;
    }

    function parseHttpRequestSize(metrics, action = 'putObject') {
        const value = parseMetric(metrics, 's3_cloudserver_http_request_size_bytes_sum', {
            method: 'PUT',
            action,
            code: '200',
        });
        return value ? parseInt(value, 10) : 0;
    }

    function parseHttpResponseSize(metrics, action = 'getObject') {
        const value = parseMetric(metrics, 's3_cloudserver_http_response_size_bytes_sum', {
            method: 'GET',
            action,
            code: '200',
        });
        return value ? parseInt(value, 10) : 0;
    }

    it('should measure http requests size on putObject', async () => {
        await fetchMetrics({ method: 'GET', url: '/metrics' }, res);
        const requestSize = parseHttpRequestSize(res.end.args[0][0]);

        monitoring.promMetrics('PUT', 'stuff', '200', 'putObject', 2357, 3572, false, null, 5723);

        await fetchMetrics({ method: 'GET', url: '/metrics' }, res);
        assert(parseHttpRequestSize(res.end.args[1][0]) === requestSize + 2357);
    });

    it('should measure http response size on getObject', async () => {
        await fetchMetrics({ method: 'GET', url: '/metrics' }, res);
        const responseSize = parseHttpResponseSize(res.end.args[0][0]);

        monitoring.promMetrics('GET', 'stuff', '200', 'getObject', 7532);

        await fetchMetrics({ method: 'GET', url: '/metrics' }, res);
        assert(parseHttpResponseSize(res.end.args[1][0]) === responseSize + 7532);
    });

    const quotaMetricNames = [
        's3_cloudserver_quota_evaluation_duration_seconds',
        's3_cloudserver_quota_metrics_retrieval_duration_seconds',
        's3_cloudserver_quota_utilization_service_available',
        's3_cloudserver_quota_buckets_count',
        's3_cloudserver_quota_accounts_count',
        's3_cloudserver_quota_unavailable_count',
    ];

    it('should register quota metrics even when quota is disabled', async () => {
        assert.strictEqual(config.isQuotaEnabled(), false);

        await fetchMetrics({ method: 'GET', url: '/metrics' }, res);
        const metrics = res.end.args[0][0];

        quotaMetricNames.forEach(name => assert(metrics.includes(name), `${name} is not registered`));
    });

    it('should report the quota counts from crrCacheToProm', async () => {
        monitoring.crrCacheToProm({
            getObjectCount: { buckets: 1, objects: 2, bucketWithQuotaCount: 3 },
            getVaultReport: { accountWithQuotaCount: 4 },
        });

        await fetchMetrics({ method: 'GET', url: '/metrics' }, res);
        const metrics = res.end.args[0][0];

        assert(metrics.includes('\ns3_cloudserver_quota_buckets_count 3'));
        assert(metrics.includes('\ns3_cloudserver_quota_accounts_count 4'));
    });

    it('should report the number of buckets of each application from crrCacheToProm', async () => {
        monitoring.crrCacheToProm({
            getObjectCount: { buckets: 3, objects: 0, bucketsByApplication: { Commvault: 2, Kasten: 1 } },
        });
        monitoring.crrCacheToProm({
            getObjectCount: { buckets: 3, objects: 0, bucketsByApplication: { Commvault: 3 } },
        });

        await fetchMetrics({ method: 'GET', url: '/metrics' }, res);
        const metrics = res.end.args[0][0];

        assert.match(metrics, /\ns3_cloudserver_application_buckets_count\{application="Commvault"\} 3\n/);
        assert.doesNotMatch(metrics, /application="Kasten"/, 'an application no longer reported is still exposed');
    });

    it('should skip an application count that is not a number', async () => {
        monitoring.crrCacheToProm({
            getObjectCount: {
                buckets: 2,
                objects: 0,
                bucketsByApplication: { Commvault: 1, constructor: 'not a count' },
            },
        });

        await fetchMetrics({ method: 'GET', url: '/metrics' }, res);
        const metrics = res.end.args[0][0];

        assert.match(metrics, /\ns3_cloudserver_application_buckets_count\{application="Commvault"\} 1\n/);
        assert.doesNotMatch(metrics, /application="constructor"/);
    });
});
