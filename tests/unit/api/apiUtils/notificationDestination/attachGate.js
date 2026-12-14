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
    let getDestination;
    let storeState;

    // The stubs answer as a Vault that knows the bucket owner and a ready
    // record store that holds every destination. A test changes the answer
    // it needs.
    beforeEach(() => {
        sinon.restore();
        destinationApi = sinon.stub(config, 'notificationDestinationApi').value({ enabled: true, bucketd: null });
        storeState = sinon.stub(recordStore, 'state').returns(recordStore.states.READY);
        getAccountIds = sinon.stub(vault, 'getAccountIds').yieldsAsync(null, { [ownerCanonicalId]: ownerAccount });
        getDestination = sinon
            .stub(recordStore, 'getDestination')
            .callsFake((accountId, name, reqLog, cb) =>
                process.nextTick(cb, null, { Name: name, AccountId: accountId }),
            );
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
            sinon.assert.calledOnce(getDestination);
            assert.deepStrictEqual(getDestination.firstCall.args.slice(0, 2), [ownerAccount, 'orders']);
        });

        it('should refuse a destination of another account with AccessDenied, log its ARN, and read no record', async () => {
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
            sinon.assert.notCalled(getDestination);
        });

        it('should refuse a missing destination with InvalidArgument that names each missing ARN', async () => {
            const missing = new Set(['orders', 'payments']);
            getDestination.callsFake((accountId, name, reqLog, cb) =>
                process.nextTick(cb, missing.has(name) ? errors.NoSuchDestination : null, { Name: name }),
            );
            const arns = [arnOf(ownerAccount, 'orders'), arnOf(ownerAccount, 'audit'), arnOf(ownerAccount, 'payments')];
            await assert.rejects(checkTenantDestinations(configOf(...arns), makeBucket(), log), err => {
                assert.strictEqual(err.message, 'InvalidArgument');
                assert.strictEqual(err.description, 'Unable to validate the following destination configurations');
                assert.deepStrictEqual(err.metadata.get('invalidArguments'), [
                    { ArgumentName: arns[0], ArgumentValue: 'The destination queue does not exist' },
                    { ArgumentName: arns[2], ArgumentValue: 'The destination queue does not exist' },
                ]);
                return true;
            });
            sinon.assert.calledOnce(getAccountIds);
        });

        // Vault does not know the bucket owner. Each answer gives AccessDenied
        // before any record read. The log tells the case where Vault gives no
        // account from the case where the account differs from the one of the
        // ARN.
        const unknownOwner = 'Vault does not know the bucket owner';
        const otherOwner = 'destination account is not the bucket owner account';
        [
            ['answers an empty map', {}, unknownOwner],
            // The in-memory Vault answers 'Not Found', which Arsenal does not
            // filter out. The gate takes it as an account id, so the log says
            // that the account differs.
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
                sinon.assert.notCalled(getDestination);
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

        // Every failure of Vault or the record store answers InternalError
        // with its standard message, and the log keeps the cause. Each case
        // sets up its stubs and gives the cause that the log must hold.
        const vaultLog = 'could not get the account of the bucket owner';
        const readLog = 'could not read a destination record';
        const refused = 'connect ECONNREFUSED 10.0.0.1:9000';
        const readFailsWith = cause => () => {
            getDestination.callsFake((accountId, name, reqLog, cb) => process.nextTick(cb, cause));
            return cause;
        };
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
            {
                what: 'the record read fails with a description of its own',
                logMessage: readLog,
                setUp: readFailsWith(errors.InternalError.customizeDescription(refused)),
            },
            {
                what: 'the record store answers a 503',
                logMessage: readLog,
                setUp: readFailsWith(errors.ServiceUnavailable.customizeDescription(refused)),
            },
            { what: 'the record store answers a 400', logMessage: readLog, setUp: readFailsWith(errors.NoLeaderForDB) },
            {
                what: 'a read fails, also when another destination is missing',
                logMessage: readLog,
                names: ['orders', 'audit'],
                failedName: 'audit',
                setUp: () => {
                    const cause = errors.InternalError.customizeDescription(refused);
                    getDestination.callsFake((accountId, name, reqLog, cb) =>
                        process.nextTick(cb, name === 'orders' ? errors.NoSuchDestination : cause),
                    );
                    return cause;
                },
            },
            {
                what: 'the record read rejects with no value',
                logMessage: readLog,
                setUp: () => {
                    // A sinon stub does not throw undefined, so a plain
                    // function does.
                    getDestination.restore();
                    sinon.replace(recordStore, 'getDestination', () => {
                        throw undefined;
                    });
                    return undefined;
                },
            },
        ].forEach(({ what, logMessage, names = ['orders'], failedName = 'orders', setUp }) => {
            it(`should answer InternalError with its standard message, and log the cause, when ${what}`, async () => {
                const cause = setUp();
                const logError = sinon.spy(log, 'error');
                const arns = names.map(name => arnOf(ownerAccount, name));
                await assert.rejects(checkTenantDestinations(configOf(...arns), makeBucket(), log), err => {
                    assert.strictEqual(err.message, 'InternalError');
                    assert.strictEqual(err.code, 500);
                    assert.strictEqual(err.description, errors.InternalError.description);
                    return true;
                });
                sinon.assert.calledOnceWithMatch(logError, logMessage);
                assert(Object.hasOwn(logError.firstCall.args[1], 'error'));
                assert.strictEqual(logError.firstCall.args[1].error, cause);
                if (logMessage === readLog) {
                    assert.strictEqual(logError.firstCall.args[1].destination, arnOf(ownerAccount, failedName));
                }
                if (logMessage === vaultLog) {
                    sinon.assert.notCalled(getDestination);
                }
            });
        });

        it('should read the destinations one at a time', async () => {
            let inFlight = 0;
            let maxInFlight = 0;
            getDestination.callsFake((accountId, name, reqLog, cb) => {
                inFlight += 1;
                maxInFlight = Math.max(maxInFlight, inFlight);
                setImmediate(() => {
                    inFlight -= 1;
                    cb(null, { Name: name });
                });
            });
            const arns = ['orders', 'audit', 'payments'].map(name => arnOf(ownerAccount, name));
            await checkTenantDestinations(configOf(...arns), makeBucket(), log);
            sinon.assert.calledThrice(getDestination);
            assert.strictEqual(maxInFlight, 1);
        });

        it('should read a destination once when several rules name it', async () => {
            const arn = arnOf(ownerAccount, 'orders');
            await checkTenantDestinations(configOf(arn, arn, arn), makeBucket(), log);
            sinon.assert.calledOnce(getAccountIds);
            sinon.assert.calledOnce(getDestination);
        });

        it('should skip the global destinations', async () => {
            await checkTenantDestinations(configOf(globalArn, arnOf(ownerAccount, 'orders')), makeBucket(), log);
            sinon.assert.calledOnce(getDestination);
            assert.deepStrictEqual(getDestination.firstCall.args.slice(0, 2), [ownerAccount, 'orders']);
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
            it(`should accept ${what} with no Vault call and no read`, async () => {
                await checkTenantDestinations(makeConfig(), makeBucket(), log);
                sinon.assert.notCalled(getAccountIds);
                sinon.assert.notCalled(getDestination);
            });
        });

        it('should refuse an owner ARN with the name of a global destination, and read no record', async () => {
            sinon.stub(config, 'bucketNotificationDestinations').value([{ resource: 'target1', type: 'dummy' }]);
            const arn = arnOf(ownerAccount, 'target1');
            await assert.rejects(
                checkTenantDestinations(configOf(arnOf(ownerAccount, 'orders'), arn, arn), makeBucket(), log),
                err => {
                    assert.strictEqual(err.message, 'InvalidArgument');
                    assert.deepStrictEqual(err.metadata.get('invalidArguments'), [
                        { ArgumentName: arn, ArgumentValue: 'The destination name is used by a global destination' },
                    ]);
                    return true;
                },
            );
            sinon.assert.notCalled(getDestination);
        });

        it('should list every ARN with a global name, in the order of the rules', async () => {
            sinon.stub(config, 'bucketNotificationDestinations').value([
                { resource: 'target1', type: 'dummy' },
                { resource: 'target2', type: 'dummy' },
            ]);
            const arns = ['target2', 'orders', 'target1'].map(name => arnOf(ownerAccount, name));
            await assert.rejects(checkTenantDestinations(configOf(...arns), makeBucket(), log), err => {
                assert.strictEqual(err.message, 'InvalidArgument');
                assert.deepStrictEqual(
                    err.metadata.get('invalidArguments').map(entry => entry.ArgumentName),
                    [arns[0], arns[2]],
                );
                return true;
            });
            sinon.assert.notCalled(getDestination);
        });

        it('should refuse an ARN of another account with the name of a global destination with AccessDenied', async () => {
            sinon.stub(config, 'bucketNotificationDestinations').value([{ resource: 'target1', type: 'dummy' }]);
            await assert.rejects(
                checkTenantDestinations(configOf(arnOf(otherAccount, 'target1')), makeBucket(), log),
                err => {
                    assert.strictEqual(err.message, 'AccessDenied');
                    return true;
                },
            );
            sinon.assert.notCalled(getDestination);
        });

        it('should read the records when the config has no global destination', async () => {
            sinon.stub(config, 'bucketNotificationDestinations').value(undefined);
            await checkTenantDestinations(configOf(arnOf(ownerAccount, 'target1')), makeBucket(), log);
            sinon.assert.calledOnce(getDestination);
            assert.deepStrictEqual(getDestination.firstCall.args.slice(0, 2), [ownerAccount, 'target1']);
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
            sinon.assert.notCalled(getDestination);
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
            sinon.assert.notCalled(getDestination);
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
            sinon.assert.notCalled(getDestination);
        });

        // The gate refuses only when a tenant ARN needs the record store.
        [recordStore.states.STARTING, recordStore.states.UNKNOWN_FORMAT, notAStoreState].forEach(state => {
            it(`should accept global ARNs alone while the record store is ${state}`, async () => {
                storeState.returns(state);
                await checkTenantDestinations(configOf(globalArn), makeBucket(), log);
                sinon.assert.notCalled(getAccountIds);
                sinon.assert.notCalled(getDestination);
            });
        });
    });
});
