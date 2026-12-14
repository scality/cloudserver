const url = require('url');
const { promisify } = require('util');
const { auth, errors, errorInstances, s3routes } = require('@scality/arsenal');

const vault = require('../auth/vault');
const recordStore = require('../api/apiUtils/notificationDestination/recordStore');
const { nameError } = require('../api/apiUtils/notificationDestination/request');
const { isNotificationDestinationServiceUser } = require('../api/apiUtils/authorization/serviceUser');

const { responseJSONBody, responseXMLBody } = s3routes.routesUtils;
auth.setHandler(vault);

const recordPath = '/_/bnaas/destination';
const accountIdPattern = /^[0-9]{12}$/;

// The answer of the CRUD router for a request with no destination name.
const missingName = errorInstances.InvalidArgument.customizeDescription(
    'A bucket notification destination name must be specified.',
);

// The answer for an accountId that is not one 12-digit account ID.
const invalidAccountId = errorInstances.InvalidArgument.customizeDescription(
    'The accountId must be a 12-digit AWS account ID.',
);

const getDestination = promisify((...args) => recordStore.getDestination(...args));

// The value of a query parameter that the caller gave once, else null.
function singleValue(value) {
    return typeof value === 'string' ? value : null;
}

// Check the signature of the request. Resolve with the error that Vault
// gives, or with the identity of the caller.
function authenticate(request, log) {
    return new Promise(resolve =>
        auth.server.doAuth(request, log, (err, userInfo) => resolve({ err, userInfo }), 's3', null),
    );
}

// The HTTP code of an error, as an integer. An error with no integer code
// answers as a server error.
function httpCodeOf(err) {
    return Number.isInteger(err.code) ? err.code : 500;
}

async function answerRecord(request, response, log) {
    const { err: authError, userInfo } = await authenticate(request, log);
    if (authError) {
        log.debug('authentication error', { error: authError, method: request.method });
        return responseJSONBody(authError, null, response, log);
    }

    const accountId = singleValue(request.query.accountId);
    const destination = singleValue(request.query.name);
    // Every answer from here on is one audit line, the record never in it.
    const answer = (err, json) => {
        log.info('notification destination record read', {
            identity: userInfo.getArn() || null,
            accountId,
            destination,
            httpCode: err ? httpCodeOf(err) : 200,
        });
        return responseJSONBody(err, json, response, log);
    };

    if (!isNotificationDestinationServiceUser(userInfo)) {
        return answer(errors.AccessDenied);
    }
    if (accountId === null || !accountIdPattern.test(accountId)) {
        return answer(invalidAccountId);
    }
    if (!destination) {
        return answer(missingName);
    }
    const invalidName = nameError(destination);
    if (invalidName) {
        return answer(invalidName);
    }

    let record;
    try {
        record = await getDestination(accountId, destination, log);
    } catch (err) {
        // The same error line as the Get API.
        if (!err.is?.NoSuchDestination) {
            log.error('could not read the destination record', {
                method: 'routeNotificationDestinationRecord',
                destinationName: destination,
                accountId,
                error: err,
            });
        }
        return answer(err);
    }
    // The body holds the record secrets, and Arsenal traces the body. The trace
    // reaches the log at the trace level, or at a later error of this request.
    return answer(null, JSON.stringify({ record }));
}

/**
 * Answer GET /_/bnaas/destination?accountId=<id>&name=<name> on the internal
 * port, to the one IAM user that the configuration names.
 * @param {string} clientIP - the IP address of the caller
 * @param {http.IncomingMessage} request - the request
 * @param {http.ServerResponse} response - the response
 * @param {object} log - the request logger
 * @return {undefined}
 */
function routeNotificationDestinationRecord(clientIP, request, response, log) {
    // Attach the apiMethod to the request, so that the server can label its metrics
    // eslint-disable-next-line no-param-reassign
    request.apiMethod = 'routeNotificationDestinationRecord';
    if (!request.isInternalServiceRequest) {
        return responseXMLBody(errors.InvalidURI, null, response, log);
    }
    const parsedUrl = url.parse(request.url, true);
    if (parsedUrl.pathname !== recordPath) {
        return responseXMLBody(errors.InvalidURI, null, response, log);
    }
    if (request.method !== 'GET') {
        return responseJSONBody(errors.MethodNotAllowed, null, response, log);
    }
    log.addDefaultFields({ clientIP, httpMethod: request.method });
    /* eslint-disable no-param-reassign */
    request.path = parsedUrl.pathname;
    request.query = parsedUrl.query;
    /* eslint-enable no-param-reassign */
    return answerRecord(request, response, log).then(
        () => undefined,
        err => {
            log.error('unexpected error in the internal record route', { error: err.message });
            return responseJSONBody(errors.InternalError, null, response, log);
        },
    );
}

module.exports = routeNotificationDestinationRecord;
