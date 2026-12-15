const { errorInstances, models } = require('@scality/arsenal');

const { config } = require('../../../Config');

/**
 * Return the account of the requester ARN, which Vault always gives with a
 * 12-digit account. Never the short ID, which is the user or role ID.
 * @param {AuthInfo} authInfo - the requester
 * @return {string} - the account ID
 */
function requesterAccountId(authInfo) {
    return models.ARN.createFromString(authInfo.getArn()).getAccountId();
}

/**
 * Tell whether a global destination uses a name. Create and the attach gate
 * refuse such a name, because the matchers of the global destinations
 * compare the name only.
 * @param {string} name - the destination name
 * @return {boolean} - true when a global destination of the config has the
 *  name
 */
function isGlobalDestinationName(name) {
    return (config.bucketNotificationDestinations || []).some(destination => destination.resource === name);
}

/**
 * The error that a destination name outside the grammar gets.
 * @param {*} name - the name query parameter
 * @return {ArsenalError|null} - InvalidDestination, or null when the name
 * is valid
 */
function nameError(name) {
    if (models.NotificationDestination.isValidName(name)) {
        return null;
    }
    return errorInstances.InvalidDestination.customizeDescription(
        'A bucket notification destination name has 1 to ' +
            `${models.NotificationDestination.nameMaxLength} letters, digits and +=,.@_- or spaces.`,
    );
}

// The version of the destination records that this server writes. Create
// and Update both write this version.
const recordModelVersion = 1;

module.exports = {
    isGlobalDestinationName,
    nameError,
    recordModelVersion,
    requesterAccountId,
};
