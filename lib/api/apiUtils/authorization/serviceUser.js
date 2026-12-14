const { timingSafeEqual } = require('crypto');

const { config } = require('../../../Config');

// Compare the ARN of the caller with a configured ARN, in constant time
// for ARNs of the same length. A missing ARN on either side is not a match.
function isServiceUser(authInfo, arn) {
    try {
        return timingSafeEqual(Buffer.from(authInfo.getArn()), Buffer.from(arn));
    } catch {
        return false;
    }
}

function isRateLimitServiceUser(authInfo) {
    return isServiceUser(authInfo, config.rateLimiting?.serviceUserArn);
}

function isNotificationDestinationServiceUser(authInfo) {
    return isServiceUser(authInfo, config.notificationDestinationApi?.serviceUserArn);
}

module.exports = {
    isRateLimitServiceUser,
    isNotificationDestinationServiceUser,
};
