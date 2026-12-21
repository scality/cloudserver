const assert = require('assert');
const sinon = require('sinon');
const { errors } = require('@scality/arsenal');

const { bucketPut } = require('../../../lib/api/bucketPut');
const bucketPutNotification = require('../../../lib/api/bucketPutNotification');
const vault = require('../../../lib/auth/vault');
const recordStore = require('../../../lib/api/apiUtils/notificationDestination/recordStore');
const { config } = require('../../../lib/Config');
const { cleanup, DummyRequestLogger, makeAuthInfo } = require('../helpers');
const metadata = require('../../../lib/metadata/wrapper');
const {
    accountId,
    arnOf,
    call,
    globalArn,
    otherAuthInfo,
    seed,
    useMemRecordStore,
} = require('../utils/notificationDestinationHelpers');

const log = new DummyRequestLogger();
const authInfo = makeAuthInfo('accessKey1');
const bucketName = 'bucketname';
const bucketPutRequest = {
    bucketName,
    headers: { host: `${bucketName}.s3.amazonaws.com` },
    url: '/',
    actionImplicitDenies: false,
};

const expectedNotifConfig = {
    queueConfig: [
        {
            id: 'notification-id',
            events: ['s3:ObjectCreated:*', 's3:ObjectTagging:*', 's3:ObjectAcl:Put'],
            queueArn: 'arn:scality:bucketnotif:::target1',
            filterRules: undefined,
        },
    ],
};

function getNotifRequest(empty) {
    const queueConfig = empty
        ? ''
        : '<QueueConfiguration>' +
          '<Id>notification-id</Id>' +
          '<Queue>arn:scality:bucketnotif:::target1</Queue>' +
          '<Event>s3:ObjectCreated:*</Event>' +
          '<Event>s3:ObjectTagging:*</Event>' +
          '<Event>s3:ObjectAcl:Put</Event>' +
          '</QueueConfiguration>';

    const notifXml =
        '<NotificationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
        `${queueConfig}` +
        '</NotificationConfiguration>';

    const putNotifConfigRequest = {
        bucketName,
        headers: {
            host: `${bucketName}.s3.amazonaws.com`,
        },
        post: notifXml,
        actionImplicitDenies: false,
    };
    return putNotifConfigRequest;
}

describe('putBucketNotification API', () => {
    before(cleanup);
    beforeEach(done => bucketPut(authInfo, bucketPutRequest, log, done));
    afterEach(cleanup);

    it('should update bucket metadata with bucket notification obj', done => {
        bucketPutNotification(authInfo, getNotifRequest(), log, err => {
            assert.ifError(err);
            return metadata.getBucket(bucketName, log, (err, bucket) => {
                assert.ifError(err);
                const bucketNotifConfig = bucket.getNotificationConfiguration();
                assert.deepStrictEqual(bucketNotifConfig, expectedNotifConfig);
                done();
            });
        });
    });

    it('should update bucket metadata with empty bucket notification', done => {
        bucketPutNotification(authInfo, getNotifRequest(true), log, err => {
            assert.ifError(err);
            return metadata.getBucket(bucketName, log, (err, bucket) => {
                assert.ifError(err);
                const bucketNotifConfig = bucket.getNotificationConfiguration();
                assert.deepStrictEqual(bucketNotifConfig, {});
                done();
            });
        });
    });
});

describe('putBucketNotification API with tenant destinations', () => {
    const ownerArn = name => arnOf(accountId, name);
    let restoreRecordStore;
    let getAccountIds;

    function notifRequest(name, ...arns) {
        const rules = arns
            .map(
                (arn, i) =>
                    `<QueueConfiguration><Id>rule-${i}</Id><Queue>${arn}</Queue>` +
                    '<Event>s3:ObjectCreated:*</Event></QueueConfiguration>',
            )
            .join('');
        return {
            bucketName: name,
            headers: { host: `${name}.s3.amazonaws.com` },
            post: `<NotificationConfiguration>${rules}</NotificationConfiguration>`,
            actionImplicitDenies: false,
        };
    }

    const putNotification = (name, ...arns) => call(bucketPutNotification, authInfo, notifRequest(name, ...arns), log);

    function storedArns() {
        return new Promise((resolve, reject) =>
            metadata.getBucket(bucketName, log, (err, bucket) =>
                err ? reject(err) : resolve(bucket.getNotificationConfiguration()?.queueConfig?.map(r => r.queueArn)),
            ),
        );
    }

    // useMemRecordStore empties the in-memory store first, so that a test
    // that stopped halfway leaves nothing to the next one. The record store
    // then reads its marker, as at server start.
    beforeEach(done => {
        sinon.restore();
        restoreRecordStore = useMemRecordStore();
        sinon.stub(config, 'notificationDestinationApi').value({ enabled: true, bucketd: null });
        getAccountIds = sinon
            .stub(vault, 'getAccountIds')
            .yieldsAsync(null, { [authInfo.getCanonicalID()]: accountId });
        recordStore.start(log, err => (err ? done(err) : bucketPut(authInfo, bucketPutRequest, log, done)));
    });

    afterEach(() => {
        sinon.restore();
        if (restoreRecordStore) {
            restoreRecordStore();
            restoreRecordStore = undefined;
        }
    });

    it('should store a tenant destination of the bucket owner', async () => {
        await seed({ Name: 'orders', AccountId: accountId }, log);
        const [err] = await putNotification(bucketName, globalArn, ownerArn('orders'));
        assert.ifError(err);
        assert.deepStrictEqual(await storedArns(), [globalArn, ownerArn('orders')]);
    });

    it('should answer NoSuchBucket to a missing bucket, before the attach gate', async () => {
        const [err] = await putNotification('nosuchbucket', ownerArn('orders'));
        assert.strictEqual(err?.message, 'NoSuchBucket');
        sinon.assert.notCalled(getAccountIds);
    });

    it('should keep the stored configuration when the gate refuses another account', async () => {
        const [firstErr] = await putNotification(bucketName, globalArn);
        assert.ifError(firstErr);
        const [err] = await putNotification(bucketName, arnOf('000000000001', 'orders'));
        assert.strictEqual(err?.message, 'AccessDenied');
        assert.deepStrictEqual(await storedArns(), [globalArn]);
    });

    it('should answer NoSuchBucket to a tenant ARN with the name of a global destination on a missing bucket', async () => {
        sinon.stub(config, 'bucketNotificationDestinations').value([{ resource: 'target1', type: 'dummy' }]);
        const [err] = await putNotification('nosuchbucket', ownerArn('target1'));
        assert.strictEqual(err?.message, 'NoSuchBucket');
        sinon.assert.notCalled(getAccountIds);
    });

    it('should answer InternalError, and keep the stored configuration, when the record read fails', async () => {
        const [firstErr] = await putNotification(bucketName, globalArn);
        assert.ifError(firstErr);
        sinon
            .stub(recordStore, 'getDestination')
            .callsFake((readAccountId, name, reqLog, cb) => process.nextTick(cb, errors.NoLeaderForDB));
        const [err] = await putNotification(bucketName, ownerArn('orders'));
        assert.strictEqual(err?.message, 'InternalError');
        assert.strictEqual(err.code, 500);
        assert.deepStrictEqual(await storedArns(), [globalArn]);
    });

    it('should answer InvalidArgument, and keep the stored configuration, when the destination does not exist', async () => {
        const [firstErr] = await putNotification(bucketName, globalArn);
        assert.ifError(firstErr);
        const [err] = await putNotification(bucketName, ownerArn('orders'));
        assert.strictEqual(err?.message, 'InvalidArgument');
        assert.deepStrictEqual(await storedArns(), [globalArn]);
    });

    it('should answer InternalError, and keep the stored configuration, when Vault fails', async () => {
        const [firstErr] = await putNotification(bucketName, globalArn);
        assert.ifError(firstErr);
        getAccountIds.yieldsAsync(new Error('socket hang up'));
        const [err] = await putNotification(bucketName, ownerArn('orders'));
        assert.strictEqual(err?.message, 'InternalError');
        assert.strictEqual(err.code, 500);
        assert.deepStrictEqual(await storedArns(), [globalArn]);
    });

    it('should refuse a requester that the bucket does not allow before the attach gate', async () => {
        const request = notifRequest(bucketName, ownerArn('orders'));
        const [err] = await call(bucketPutNotification, otherAuthInfo, request, log);
        assert.strictEqual(err?.message, 'AccessDenied');
        sinon.assert.notCalled(getAccountIds);
    });
});
