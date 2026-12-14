const { promisify } = require('util');
const { errors, models } = require('@scality/arsenal');

const { config } = require('../../../Config');
const vault = require('../../../auth/vault');
const recordStore = require('./recordStore');

// vault.getAccountIds reads this.client, so a bare promisify of it would
// lose `this` and fail in production. Each call also goes to the method that the module
// holds at that time, so that a stub of the method applies too.
const getAccountIds = promisify((...args) => vault.getAccountIds(...args));

/**
 * Tell a tenant destination ARN from a global one. A tenant ARN has an
 * account field. When the destination API is off, no ARN is a tenant ARN:
 * each ARN takes the check of the global destinations, as before the API.
 * @param {string} queueArn - the destination ARN of a notification rule
 * @return {boolean} - true for a tenant ARN
 */
function isTenantArn(queueArn) {
    return config.notificationDestinationApi.enabled === true && Boolean(queueArn.split(':')[4]);
}

/**
 * The attach gate. It checks the tenant destination ARNs of a bucket
 * notification configuration, after the bucket lookup. Each tenant ARN must
 * name the account of the bucket owner. The gate refuses while the record
 * store is not ready. When Vault fails, the gate refuses with
 * InternalError.
 * @param {object} notifConfig - the configuration that
 *  getNotificationConfiguration gives
 * @param {BucketInfo} bucket - the bucket of the request
 * @param {RequestLogger} log - the request logger
 * @return {Promise<undefined>} - rejects with ServiceUnavailable or
 *  NotImplemented when the record store is not ready, with AccessDenied, or
 *  with InternalError when Vault fails
 */
async function checkTenantDestinations(notifConfig, bucket, log) {
    const arns = new Set((notifConfig?.queueConfig || []).map(rule => rule.queueArn).filter(isTenantArn));
    if (arns.size === 0) {
        return;
    }
    const logFields = { method: 'checkTenantDestinations', bucketName: bucket.getName() };

    // The gate refuses while the record store is not ready. When the marker
    // holds a key format that this code does not know, the answer is
    // NotImplemented. In every other state that is not ready, such as before
    // the record store reads its marker, the answer is ServiceUnavailable.
    // The destination API refuses only the starting and unknown-format
    // states. The gate refuses every other state too, because it is the only
    // place that checks the owner of a tenant ARN: a state that this code
    // does not know must not let an ARN through. Both answers come before
    // any Vault call.
    const storeState = recordStore.state();
    if (storeState === recordStore.states.UNKNOWN_FORMAT) {
        log.debug('bucket notification destination record store holds an unknown key format', logFields);
        throw errors.NotImplemented;
    }
    if (storeState !== recordStore.states.READY) {
        log.debug('bucket notification destination record store is not ready', { ...logFields, storeState });
        throw errors.ServiceUnavailable;
    }

    const destinations = [...arns].map(arn => ({ arn, ...models.NotificationDestination.parseArn(arn) }));

    const owner = bucket.getOwner();
    let accountIds;
    try {
        accountIds = await getAccountIds([owner], log);
    } catch (err) {
        // The answer is InternalError with its standard message, never
        // AccessDenied: a 403 would show an outage of Vault as a refused
        // access. The error of Vault can have an internal code or a 4xx
        // code, and none of these goes to the client. The log keeps it.
        log.error('could not get the account of the bucket owner', { ...logFields, error: err });
        throw errors.InternalError;
    }
    // AWS answers InvalidArgument when the policy of a destination does
    // not let S3 publish to it. A tenant destination has no policy: only
    // the buckets of the account that owns it may use it. An ARN of
    // another account is a refused access, not a bad argument, so the
    // answer is AccessDenied.
    const ownerAccountId = accountIds?.[owner];
    if (!ownerAccountId) {
        log.debug('Vault does not know the bucket owner', { ...logFields, destinations: [...arns] });
        throw errors.AccessDenied;
    }
    const refused = destinations.filter(destination => destination.accountId !== ownerAccountId);
    if (refused.length > 0) {
        log.debug('destination account is not the bucket owner account', {
            ...logFields,
            ownerAccountId,
            destinations: refused.map(({ arn }) => arn),
        });
        throw errors.AccessDenied;
    }
}

module.exports = {
    checkTenantDestinations,
    isTenantArn,
};
