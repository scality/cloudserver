'use strict';

const { stderrUtils } = require('werelogs');
stderrUtils.catchAndTimestampWarning();
process.on('uncaughtExceptionMonitor', stderrUtils.printErrorWithTimestamp);

const tracing = require('@scality/arsenal/build/lib/tracing');

if (tracing.isEnabled()) {
    tracing.init({
        serviceName: 'cloudserver',
        serviceVersion: require('./package.json').version,
        instrumentations: () => {
            const { HttpInstrumentation } = require('@opentelemetry/instrumentation-http');
            const { IORedisInstrumentation } = require('@opentelemetry/instrumentation-ioredis');
            const { MongoDBInstrumentation } = require('@opentelemetry/instrumentation-mongodb');
            const healthPaths = ['/live', '/ready', '/_/healthcheck', '/_/healthcheck/deep', '/metrics'];
            return [
                new HttpInstrumentation(tracing.makeHttpInstrumentationConfig({ healthPaths })),
                new IORedisInstrumentation({ requireParentSpan: true }),
                new MongoDBInstrumentation({ enhancedDatabaseReporting: false }),
            ];
        },
    });
}

require('./lib/server.js')();
