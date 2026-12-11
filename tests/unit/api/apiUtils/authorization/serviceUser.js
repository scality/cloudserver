const assert = require('assert');
const sinon = require('sinon');

const { config } = require('../../../../../lib/Config');
const { isNotificationDestinationServiceUser } = require('../../../../../lib/api/apiUtils/authorization/serviceUser');
const { makeIdentity } = require('../../../utils/notificationDestinationHelpers');

const serviceUserArn = 'arn:aws:iam::123456789012:user/reader';
const shortid = 'AIDAREADER0000000000';

describe('isNotificationDestinationServiceUser', () => {
    beforeEach(() => {
        sinon.restore();
        sinon.stub(config, 'notificationDestinationApi').value({ enabled: true, serviceUserArn });
    });

    afterEach(() => {
        sinon.restore();
    });

    it('should return true for the configured ARN', () => {
        assert.strictEqual(isNotificationDestinationServiceUser(makeIdentity(serviceUserArn, shortid)), true);
    });

    it('should return false for another ARN of the same length', () => {
        const other = 'arn:aws:iam::123456789012:user/writer';
        assert.strictEqual(other.length, serviceUserArn.length);
        assert.strictEqual(isNotificationDestinationServiceUser(makeIdentity(other, shortid)), false);
    });

    it('should return false for another ARN of another length', () => {
        const other = 'arn:aws:iam::123456789012:user/reader-two';
        assert.notStrictEqual(other.length, serviceUserArn.length);
        assert.strictEqual(isNotificationDestinationServiceUser(makeIdentity(other, shortid)), false);
    });

    it('should return false when serviceUserArn is null', () => {
        sinon.restore();
        sinon.stub(config, 'notificationDestinationApi').value({ enabled: true, serviceUserArn: null });
        assert.strictEqual(isNotificationDestinationServiceUser(makeIdentity(serviceUserArn, shortid)), false);
    });

    it('should return false for an AuthInfo with no ARN', () => {
        assert.strictEqual(isNotificationDestinationServiceUser(makeIdentity(undefined, shortid)), false);
    });
});
