const { promisify } = require('util');
const { errors, errorInstances, models } = require('@scality/arsenal');

const { config } = require('../../../Config');
const vault = require('../../../auth/vault');
const recordStore = require('./recordStore');
const { isGlobalDestinationName } = require('./request');

// vault.getAccountIds reads this.client, so a bare promisify of it would
// lose `this` and fail in production. Each call also goes to the method that
// the module holds at that time, so that a stub of the method applies too.
const getAccountIds = promisify((...args) => vault.getAccountIds(...args));
// The record store method needs no `this`. The wrapper makes a stub of the
// method apply too.
const getDestination = promisify((...args) => recordStore.getDestination(...args));

const destinationNotFound = 'The destination queue does not exist';
const globalNameUsed = 'The destination name is used by a global destination';

/**
 * The error of a configuration with destinations that cannot be used, as
 * the check of the global destinations answers it.
 * @param {object[]} invalidArguments - one { ArgumentName, ArgumentValue }
 *  for each destination ARN that cannot be used
 * @return {ArsenalError} - InvalidArgument with the ARNs in its metadata
 */
function destinationsError(invalidArguments) {
    return errorInstances.InvalidArgument.customizeDescription(
        'Unable to validate the following destination configurations',
    ).addMetadataEntry('invalidArguments', invalidArguments);
}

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
 * Read the record of a destination.
 * @param {object} destination - the parsed ARN, with accountId and name
 * @param {RequestLogger} log - the request logger
 * @return {Promise<boolean>} - false when the record does not exist. It
 *  rejects with any other error of the record store.
 */
async function destinationExists({ accountId, name }, log) {
    try {
        await getDestination(accountId, name, log);
        return true;
    } catch (err) {
        if (err?.is?.NoSuchDestination) {
            return false;
        }
        throw err;
    }
}

/**
 * The attach gate. It checks the tenant destination ARNs of a bucket
 * notification configuration, after the bucket lookup. Each tenant ARN must
 * name the account of the bucket owner and a destination record of that
 * account, and no global destination may use its name. The gate refuses
 * while the record store is not ready. It reads one record for each
 * distinct ARN, one at a time. When Vault or the record store fails, the
 * gate refuses with InternalError.
 * @param {object} notifConfig - the configuration that
 *  getNotificationConfiguration gives
 * @param {BucketInfo} bucket - the bucket of the request
 * @param {RequestLogger} log - the request logger
 * @return {Promise<undefined>} - rejects with ServiceUnavailable or
 *  NotImplemented when the record store is not ready, with AccessDenied or
 *  InvalidArgument, or with InternalError when Vault or the record store
 *  fails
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
    // any Vault call. The gate also reads records below, and a store that is
    // not ready cannot answer those reads.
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
    // answer is AccessDenied. The gate compares the accounts before it
    // reads a record. Thus the answer never tells whether another account
    // has a destination of that name.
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

    // The matchers of the global destinations compare the name only, so they
    // would send the events of a tenant ARN with a global name to the global
    // destination. Create refuses such a name for the same reason. The gate
    // refuses it after the owner check, so that an ARN of another account
    // always gets AccessDenied, whatever its name. It refuses it before any
    // record read, so that a refused ARN costs no read.
    const globalNames = destinations.filter(({ name }) => isGlobalDestinationName(name));
    if (globalNames.length > 0) {
        log.debug('destination name is used by a global destination', {
            ...logFields,
            destinations: globalNames.map(({ arn }) => arn),
        });
        throw destinationsError(
            globalNames.map(({ arn }) => ({
                ArgumentName: arn,
                ArgumentValue: globalNameUsed,
            })),
        );
    }

    // One read at a time: no rule limit applies yet, so a request with many
    // ARNs must not send as many reads to the records cluster at once.
    const missing = [];
    for (const destination of destinations) {
        let found;
        try {
            found = await destinationExists(destination, log);
        } catch (err) {
            // The answer is InternalError with its standard message. An
            // error of the record store can have an internal code, a 4xx
            // code such as NoLeaderForDB, or the address of the records
            // cluster in its description. None of these goes to the client.
            // The log keeps the cause.
            log.error('could not read a destination record', {
                ...logFields,
                destination: destination.arn,
                error: err,
            });
            throw errors.InternalError;
        }
        if (!found) {
            missing.push(destination);
        }
    }
    // A Delete of a destination can land after its read and before the
    // bucket write. The bucket then keeps an ARN with no destination, as
    // after a Delete that comes later.
    if (missing.length > 0) {
        log.debug('destination not found', { ...logFields, destinations: missing.map(({ arn }) => arn) });
        throw destinationsError(missing.map(({ arn }) => ({ ArgumentName: arn, ArgumentValue: destinationNotFound })));
    }
}

module.exports = {
    checkTenantDestinations,
    destinationNotFound,
    destinationsError,
    isTenantArn,
};
