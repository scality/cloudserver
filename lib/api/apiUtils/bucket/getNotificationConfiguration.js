const { errorInstances, models } = require('@scality/arsenal');
const { NotificationConfiguration, NotificationDestination } = models;

const { config } = require('../../../Config');
const { destinationNotFound, destinationsError, isTenantArn } = require('../notificationDestination/attachGate');

function getNotificationConfiguration(parsedXml) {
    const notifConfig = new NotificationConfiguration(parsedXml).getValidatedNotificationConfiguration();
    // if notifConfig is empty object, effectively delete notification configuration
    if (notifConfig.error || Object.keys(notifConfig).length === 0) {
        return notifConfig;
    }
    // A tenant ARN takes the attach gate after the bucket lookup. Here it
    // has to parse. The gate refuses a tenant ARN with the name of a global
    // destination. The other ARNs take the check of the global destinations.
    const hasGlobalArn = notifConfig.queueConfig.some(t => !isTenantArn(t.queueArn));
    if (hasGlobalArn && !config.bucketNotificationDestinations) {
        return {
            error: errorInstances.InvalidArgument.customizeDescription(
                'Unable to validate the following destination configurations',
            ),
        };
    }
    const targets = new Set((config.bucketNotificationDestinations || []).map(t => t.resource));
    // getting invalid targets
    const invalidTargets = [];
    notifConfig.queueConfig.forEach(({ queueArn }) => {
        if (isTenantArn(queueArn)) {
            if (!NotificationDestination.parseArn(queueArn)) {
                invalidTargets.push({ ArgumentName: queueArn, ArgumentValue: 'The destination ARN is not valid' });
            }
        } else if (!targets.has(queueArn.split(':')[5])) {
            invalidTargets.push({ ArgumentName: queueArn, ArgumentValue: destinationNotFound });
        }
    });
    if (invalidTargets.length > 0) {
        return { error: destinationsError(invalidTargets) };
    }
    return notifConfig;
}

module.exports = getNotificationConfiguration;
