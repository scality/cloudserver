const MetadataWrapper = require('@scality/arsenal').storage.metadata.MetadataWrapper;
const { config } = require('../Config');
const logger = require('../utilities/logger');
const constants = require('../../constants');
const bucketclient = require('@scality/bucketclient');

const clientName = config.backends.metadata;
let params;
if (clientName === 'mem') {
    params = {};
} else if (clientName === 'file') {
    params = {
        metadataClient: {
            host: config.metadataClient.host,
            port: config.metadataClient.port,
        },
        constants: {
            usersBucket: constants.usersBucket,
            splitter: constants.splitter,
        },
        noDbOpen: null,
    };
} else if (clientName === 'scality') {
    params = {
        bucketdBootstrap: config.bucketd.bootstrap,
        bucketdLog: config.bucketd.log,
        https: config.https,
    };
} else if (clientName === 'mongodb') {
    params = {
        mongodb: config.mongodb,
        replicationGroupId: config.replicationGroupId,
        instanceId: config.instanceId,
        config,
        locations: config.locationConstraints,
        hideNonLocalizedVersions: true,
    };
} else if (clientName === 'cdmi') {
    params = {
        cdmi: config.cdmi,
    };
}

const metadata = new MetadataWrapper(config.backends.metadata, params, bucketclient, logger);
// experiment: MPU keys under the \x7fU prefix of the bucket instead of a shadow bucket
if (clientName === 'scality') {
    require('./mpuNamespace').install(metadata);
}
module.exports = metadata;
