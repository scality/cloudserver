const assert = require('assert');
const sinon = require('sinon');
const { errors, models } = require('@scality/arsenal');

const {
    checkTenantDestinations,
    isTenantArn,
} = require('../../../../../lib/api/apiUtils/notificationDestination/attachGate');
const recordStore = require('../../../../../lib/api/apiUtils/notificationDestination/recordStore');
const vault = require('../../../../../lib/auth/vault');
const { config } = require('../../../../../lib/Config');
const { DummyRequestLogger } = require('../../../helpers');
const { arnOf, globalArn } = require('../../../utils/notificationDestinationHelpers');

const log = new DummyRequestLogger();

// A value that the record store never gives as a state, for the guard that
// refuses every state other than ready.
const notAStoreState = 'not-a-state-of-the-store';

const ownerCanonicalId = '79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be';
const ownerAccount = '123456789012';
const otherAccount = '000000000001';

// vaultclient answers a failure with a plain object, not an Arsenal error.
// A lost connection gives its InternalError, and an answer of Vault gives
// the code of that answer.
const vaultInternalError = {
    code: 500,
    description: 'We encountered an internal error. Please try again.',
    InternalError: true,
};
const vaultUnavailable = {
    code: 'ServiceUnavailable',
    description: 'The request has failed due to a temporary failure of the server.',
    ServiceUnavailable: true,
};

// A configuration as getNotificationConfiguration gives it, one rule for
// each ARN.
function configOf(...arns) {
    return {
        queueConfig: arns.map((queueArn, i) => ({
            id: `rule-${i}`,
            events: ['s3:ObjectCreated:*'],
            queueArn,
            filterRules: undefined,
        })),
    };
}

function makeBucket() {
    return new models.BucketInfo('bucketname', ownerCanonicalId, 'owner', new Date().toJSON());
}

describe('notification destination attach gate', () => {
    let destinationApi;
    let getAccountIds;
    let storeState;

    // The stubs answer as a Vault that knows the bucket owner and a ready
    // record store. A test changes the answer it needs.
    beforeEach(() => {
        sinon.restore();
        destinationApi = sinon.stub(config, 'notificationDestinationApi').value({ enabled: true, bucketd: null });
        storeState = sinon.stub(recordStore, 'state').returns(recordStore.states.READY);
        getAccountIds = sinon.stub(vault, 'getAccountIds').yieldsAsync(null, { [ownerCanonicalId]: ownerAccount });
    });

    afterEach(() => sinon.restore());

    describe('isTenantArn', () => {
        it('should be true for an ARN with an account when the switch is on', () => {
            assert.strictEqual(isTenantArn(arnOf(ownerAccount, 'orders')), true);
        });

        it('should be false for an ARN with no account', () => {
            assert.strictEqual(isTenantArn(globalArn), false);
        });

        it('should be false for an ARN with an account when the switch is off', () => {
            destinationApi.value({ enabled: false, bucketd: null });
            assert.strictEqual(isTenantArn(arnOf(ownerAccount, 'orders')), false);
        });
    });

    describe('checkTenantDestinations', () => {
        it('should accept a destination of the account of the bucket owner', async () => {
            await checkTenantDestinations(configOf(arnOf(ownerAccount, 'orders')), makeBucket(), log);
            sinon.assert.calledOnce(getAccountIds);
            assert.deepStrictEqual(getAccountIds.firstCall.args[0], [ownerCanonicalId]);
        });

        it('should refuse a destination of another account with AccessDenied, and log its ARN', async () => {
            const arns = [arnOf(ownerAccount, 'orders'), arnOf(otherAccount, 'orders')];
            const logDebug = sinon.spy(log, 'debug');
            await assert.rejects(checkTenantDestinations(configOf(...arns), makeBucket(), log), err => {
                assert.strictEqual(err.message, 'AccessDenied');
                return true;
            });
            sinon.assert.calledWithMatch(logDebug, 'destination account is not the bucket owner account', {
                ownerAccountId: ownerAccount,
                destinations: [arnOf(otherAccount, 'orders')],
            });
        });

        // Vault does not know the bucket owner. Each answer gives AccessDenied.
        // The log tells the case where Vault gives no account from the case
        // where the account differs from the one of the ARN.
        const unknownOwner = 'Vault does not know the bucket owner';
        const otherOwner = 'destination account is not the bucket owner account';
        [
            ['answers an empty map', {}, unknownOwner],
            // The in-memory Vault answers 'Not Found', which Arsenal does not
            // filter out. The gate takes it as an account id, so the log says that the
            // account differs.
            ['answers Not Found', { [ownerCanonicalId]: 'Not Found' }, otherOwner],
            ['answers no account and no error', undefined, unknownOwner],
        ].forEach(([what, accountIds, logMessage]) => {
            it(`should refuse with AccessDenied when Vault ${what} for the bucket owner`, async () => {
                getAccountIds.yieldsAsync(null, accountIds);
                const logDebug = sinon.spy(log, 'debug');
                await assert.rejects(
                    checkTenantDestinations(configOf(arnOf(ownerAccount, 'orders')), makeBucket(), log),
                    err => {
                        assert.strictEqual(err.message, 'AccessDenied');
                        return true;
                    },
                );
                sinon.assert.calledWithMatch(logDebug, logMessage, {
                    destinations: [arnOf(ownerAccount, 'orders')],
                });
            });
        });

        // parseArn gives no account for an ARN it refuses. When Vault also
        // gives no owner account, the two must not count as equal.
        it('should refuse with AccessDenied for an ARN that parseArn refuses when Vault knows no owner', async () => {
            getAccountIds.yieldsAsync(null, {});
            await assert.rejects(
                checkTenantDestinations(configOf(arnOf('12345', 'orders')), makeBucket(), log),
                err => {
                    assert.strictEqual(err.message, 'AccessDenied');
                    return true;
                },
            );
        });

        // Every failure of Vault answers InternalError with its standard
        // message, and the log keeps the cause. Each case sets up its stubs
        // and gives the cause that the log must hold.
        const vaultLog = 'could not get the account of the bucket owner';
        const vaultFailsWith = cause => () => {
            getAccountIds.yieldsAsync(cause);
            return cause;
        };
        [
            { what: 'Vault cannot be reached', logMessage: vaultLog, setUp: vaultFailsWith(vaultInternalError) },
            { what: 'Vault answers a 503', logMessage: vaultLog, setUp: vaultFailsWith(vaultUnavailable) },
            {
                what: 'Vault fails with an error that is not an S3 error',
                logMessage: vaultLog,
                setUp: vaultFailsWith(new Error('socket hang up')),
            },
        ].forEach(({ what, logMessage, setUp }) => {
            it(`should answer InternalError with its standard message, and log the cause, when ${what}`, async () => {
                const cause = setUp();
                const logError = sinon.spy(log, 'error');
                await assert.rejects(
                    checkTenantDestinations(configOf(arnOf(ownerAccount, 'orders')), makeBucket(), log),
                    err => {
                        assert.strictEqual(err.message, 'InternalError');
                        assert.strictEqual(err.code, 500);
                        assert.strictEqual(err.description, errors.InternalError.description);
                        return true;
                    },
                );
                sinon.assert.calledOnceWithMatch(logError, logMessage);
                assert(Object.hasOwn(logError.firstCall.args[1], 'error'));
                assert.strictEqual(logError.firstCall.args[1].error, cause);
            });
        });

        it('should refuse with ServiceUnavailable while the record store has not read its marker', async () => {
            storeState.returns(recordStore.states.STARTING);
            await assert.rejects(
                checkTenantDestinations(configOf(arnOf(ownerAccount, 'orders')), makeBucket(), log),
                err => {
                    assert.strictEqual(err.message, 'ServiceUnavailable');
                    return true;
                },
            );
            sinon.assert.notCalled(getAccountIds);
        });

        it('should refuse with ServiceUnavailable when the record store is in a state that is not ready', async () => {
            storeState.returns(notAStoreState);
            await assert.rejects(
                checkTenantDestinations(configOf(arnOf(ownerAccount, 'orders')), makeBucket(), log),
                err => {
                    assert.strictEqual(err.message, 'ServiceUnavailable');
                    return true;
                },
            );
            sinon.assert.notCalled(getAccountIds);
        });

        it('should refuse with NotImplemented when the record store holds an unknown key format', async () => {
            storeState.returns(recordStore.states.UNKNOWN_FORMAT);
            await assert.rejects(
                checkTenantDestinations(configOf(arnOf(ownerAccount, 'orders')), makeBucket(), log),
                err => {
                    assert.strictEqual(err.message, 'NotImplemented');
                    return true;
                },
            );
            sinon.assert.notCalled(getAccountIds);
        });

        // The gate refuses only when a tenant ARN needs the record store.
        [recordStore.states.STARTING, recordStore.states.UNKNOWN_FORMAT, notAStoreState].forEach(state => {
            it(`should accept global ARNs alone while the record store is ${state}`, async () => {
                storeState.returns(state);
                await checkTenantDestinations(configOf(globalArn), makeBucket(), log);
                sinon.assert.notCalled(getAccountIds);
            });
        });

        it('should skip the global destinations', async () => {
            await checkTenantDestinations(configOf(globalArn, arnOf(ownerAccount, 'orders')), makeBucket(), log);
            sinon.assert.calledOnce(getAccountIds);
        });

        [
            ['global destinations only', () => configOf(globalArn)],
            ['an empty configuration', () => ({})],
            [
                'a tenant destination when the switch is off',
                () => {
                    destinationApi.value({ enabled: false, bucketd: null });
                    // The server never starts the record store when the switch is off.
                    storeState.returns(recordStore.states.STARTING);
                    return configOf(arnOf(otherAccount, 'orders'));
                },
            ],
        ].forEach(([what, makeConfig]) => {
            it(`should accept ${what} with no Vault call`, async () => {
                await checkTenantDestinations(makeConfig(), makeBucket(), log);
                sinon.assert.notCalled(getAccountIds);
            });
        });
    });
});
