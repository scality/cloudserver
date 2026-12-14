const assert = require('assert');
const sinon = require('sinon');
const { config } = require('../../../../lib/Config');
const errors = require('@scality/arsenal').errors;

const getNotificationConfiguration = require('../../../../lib/api/apiUtils/bucket/getNotificationConfiguration');
const { arnOf, globalArn } = require('../../utils/notificationDestinationHelpers');

const parsedXml = {
    NotificationConfiguration: {
        QueueConfiguration: [
            {
                Id: ['notification-id'],
                Event: ['s3:ObjectCreated:*'],
                Queue: ['arn:scality:bucketnotif:::target1'],
            },
        ],
    },
};

const expectedConfig = {
    queueConfig: [
        {
            events: ['s3:ObjectCreated:*'],
            queueArn: 'arn:scality:bucketnotif:::target1',
            id: 'notification-id',
            filterRules: undefined,
        },
    ],
};

const destination1 = [
    {
        resource: 'target1',
        type: 'dummy',
        host: 'localhost:6000',
    },
];

const destinations2 = [
    {
        resource: 'target2',
        type: 'dummy',
        host: 'localhost:6000',
    },
];

describe('getNotificationConfiguration', () => {
    afterEach(() => sinon.restore());

    it('should return notification configuration', done => {
        sinon.stub(config, 'bucketNotificationDestinations').value(destination1);
        const notifConfig = getNotificationConfiguration(parsedXml);
        assert.deepEqual(notifConfig, expectedConfig);
        return done();
    });

    it('should return empty notification configuration', done => {
        sinon.stub(config, 'bucketNotificationDestinations').value(destination1);
        const notifConfig = getNotificationConfiguration({
            NotificationConfiguration: {},
        });
        assert.deepEqual(notifConfig, {});
        return done();
    });

    it('should return error if no destinations found', done => {
        sinon.stub(config, 'bucketNotificationDestinations').value([]);
        const notifConfig = getNotificationConfiguration(parsedXml);
        assert.deepEqual(notifConfig.error, errors.InvalidArgument);
        return done();
    });

    it('should return error if destination invalid', done => {
        sinon.stub(config, 'bucketNotificationDestinations').value(destinations2);
        const notifConfig = getNotificationConfiguration(parsedXml);
        assert.deepEqual(notifConfig.error, errors.InvalidArgument);
        const invalidArguments = notifConfig.error.metadata.get('invalidArguments');
        assert.deepEqual(invalidArguments, [
            {
                ArgumentName: 'arn:scality:bucketnotif:::target1',
                ArgumentValue: 'The destination queue does not exist',
            },
        ]);
        return done();
    });
});

describe('getNotificationConfiguration with tenant destinations', () => {
    const tenantArn = name => arnOf('123456789012', name);
    const notFound = 'The destination queue does not exist';

    // A parsed XML body with one rule for each ARN.
    function xmlOf(...arns) {
        return {
            NotificationConfiguration: {
                QueueConfiguration: arns.map((arn, i) => ({
                    Id: [`rule-${i}`],
                    Event: ['s3:ObjectCreated:*'],
                    Queue: [arn],
                })),
            },
        };
    }

    let destinationApi;
    let globalDestinations;

    beforeEach(() => {
        sinon.restore();
        destinationApi = sinon.stub(config, 'notificationDestinationApi').value({ enabled: true, bucketd: null });
        globalDestinations = sinon.stub(config, 'bucketNotificationDestinations').value(destination1);
    });

    afterEach(() => sinon.restore());

    describe('when the destination API is on', () => {
        it('should leave a tenant ARN to the attach gate', () => {
            const arn = tenantArn('orders');
            const notifConfig = getNotificationConfiguration(xmlOf(arn));
            assert.strictEqual(notifConfig.error, undefined);
            assert.deepStrictEqual(
                notifConfig.queueConfig.map(rule => rule.queueArn),
                [arn],
            );
        });

        it('should leave a tenant ARN with the name of a global destination to the attach gate', () => {
            const arn = tenantArn('target1');
            const notifConfig = getNotificationConfiguration(xmlOf(tenantArn('orders'), arn));
            assert.strictEqual(notifConfig.error, undefined);
            assert.deepStrictEqual(
                notifConfig.queueConfig.map(rule => rule.queueArn),
                [tenantArn('orders'), arn],
            );
        });

        it('should need no global destination for a configuration of tenant ARNs only', () => {
            globalDestinations.value(undefined);
            const notifConfig = getNotificationConfiguration(xmlOf(tenantArn('orders'), tenantArn('audit')));
            assert.strictEqual(notifConfig.error, undefined);
            assert.strictEqual(notifConfig.queueConfig.length, 2);
        });

        it('should refuse a global ARN with no global destination next to a tenant ARN', () => {
            globalDestinations.value(undefined);
            const notifConfig = getNotificationConfiguration(xmlOf(globalArn, tenantArn('orders')));
            assert.strictEqual(notifConfig.error.message, 'InvalidArgument');
        });

        it('should name only the global ARN that has no global destination', () => {
            const unknownGlobal = 'arn:scality:bucketnotif:::target2';
            const notifConfig = getNotificationConfiguration(xmlOf(unknownGlobal, tenantArn('orders')));
            assert.strictEqual(notifConfig.error.message, 'InvalidArgument');
            assert.deepStrictEqual(notifConfig.error.metadata.get('invalidArguments'), [
                { ArgumentName: unknownGlobal, ArgumentValue: notFound },
            ]);
        });

        [
            ['an account that is not 12 digits', 'arn:scality:bucketnotif::abc:target1'],
            ['a region', 'arn:scality:bucketnotif:us-east-1:123456789012:target1'],
            ['a name with a character that names do not allow', 'arn:scality:bucketnotif::123456789012:target/1'],
        ].forEach(([what, arn]) => {
            it(`should refuse a tenant ARN with ${what}, and name it`, () => {
                const notifConfig = getNotificationConfiguration(xmlOf(arn));
                assert.strictEqual(notifConfig.error.message, 'InvalidArgument');
                assert.deepStrictEqual(notifConfig.error.metadata.get('invalidArguments'), [
                    { ArgumentName: arn, ArgumentValue: 'The destination ARN is not valid' },
                ]);
            });
        });

        it('should name a tenant ARN that is not valid and a global ARN with no global destination, in rule order', () => {
            const badTenant = 'arn:scality:bucketnotif::abc:orders';
            const unknownGlobal = 'arn:scality:bucketnotif:::target2';
            const notifConfig = getNotificationConfiguration(xmlOf(badTenant, unknownGlobal));
            assert.strictEqual(notifConfig.error.message, 'InvalidArgument');
            assert.deepStrictEqual(notifConfig.error.metadata.get('invalidArguments'), [
                { ArgumentName: badTenant, ArgumentValue: 'The destination ARN is not valid' },
                { ArgumentName: unknownGlobal, ArgumentValue: notFound },
            ]);
        });
    });

    describe('when the destination API is off', () => {
        beforeEach(() => destinationApi.value({ enabled: false, bucketd: null }));

        it('should accept an ARN with an account by the name of a global destination', () => {
            const notifConfig = getNotificationConfiguration(xmlOf(tenantArn('target1')));
            assert.strictEqual(notifConfig.error, undefined);
        });

        it('should accept an ARN with an account that is not valid, by its name', () => {
            const notifConfig = getNotificationConfiguration(xmlOf('arn:scality:bucketnotif::abc:target1'));
            assert.strictEqual(notifConfig.error, undefined);
        });

        it('should refuse an ARN with an account whose name is not a global destination', () => {
            const arn = tenantArn('orders');
            const notifConfig = getNotificationConfiguration(xmlOf(arn));
            assert.strictEqual(notifConfig.error.message, 'InvalidArgument');
            assert.deepStrictEqual(notifConfig.error.metadata.get('invalidArguments'), [
                { ArgumentName: arn, ArgumentValue: notFound },
            ]);
        });
    });
});
