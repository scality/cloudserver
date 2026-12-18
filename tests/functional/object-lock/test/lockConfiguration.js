const assert = require('assert');

const {
    CLEANUP_TIMEOUT,
    cleanupAll,
    crc32b64,
    createLockBucket,
    expectStatus,
    getLockConfig,
    itSkipOnS3C,
    lockConfigXml,
    md5,
    NS,
    putLockConfig,
    req,
} = require('../lib/helpers');

const LOCK_CONFIG_OPEN = `<ObjectLockConfiguration ${NS}>`;
const ENABLED = '<ObjectLockEnabled>Enabled</ObjectLockEnabled>';
const GOVERNANCE_MODE = '<Mode>GOVERNANCE</Mode>';
const COMPLIANCE_MODE = '<Mode>COMPLIANCE</Mode>';
const rule = inner => `<Rule><DefaultRetention>${inner}</DefaultRetention></Rule>`;
/** Config body with a raw DefaultRetention content. */
const withDefaultRetention = inner => ({
    raw: `${LOCK_CONFIG_OPEN}${ENABLED}${rule(inner)}</ObjectLockConfiguration>`,
});
const withRaw = inner => ({ raw: `${LOCK_CONFIG_OPEN}${inner}</ObjectLockConfiguration>` });
/** GET answer without the XML prolog and namespace, to compare the exact content. */
const normalize = body =>
    body
        .replace(/<\?xml[^>]*\?>\s*/, '')
        .replace(/ xmlns="[^"]*"/, '')
        .trim();
const expectedConfig = inner => `<ObjectLockConfiguration>${ENABLED}${inner}</ObjectLockConfiguration>`;

/** PUT must succeed and GET must return exactly `expected`. */
async function putOk(bucket, config, expected) {
    expectStatus(await putLockConfig(bucket, config), 200);
    const lockConfig = await getLockConfig(bucket);
    expectStatus(lockConfig, 200);
    assert.strictEqual(normalize(lockConfig.body), expected);
}

// A known config to put before a refused PUT, to check that the refusal leaves it as is.
const BASELINE_CONFIG = { mode: 'GOVERNANCE', days: 1 };
const BASELINE = expectedConfig(rule(`${GOVERNANCE_MODE}<Days>1</Days>`));

const putBaseline = bucket => putOk(bucket, BASELINE_CONFIG, BASELINE);

async function expectBaseline(bucket) {
    const lockConfig = await getLockConfig(bucket);
    expectStatus(lockConfig, 200);
    assert.strictEqual(normalize(lockConfig.body), BASELINE);
}

describe('Object Lock: bucket lock configuration', () => {
    after(async function cleanup() {
        this.timeout(CLEANUP_TIMEOUT);
        await cleanupAll();
    });

    describe('PutObjectLockConfiguration: valid configurations', () => {
        let bucket;
        beforeEach(async () => {
            bucket = await createLockBucket('valid');
        });

        it('should accept Enabled without a Rule', async () => {
            await putOk(bucket, {}, expectedConfig(''));
        });

        const accepted = [
            ['GOVERNANCE Days 1', { mode: 'GOVERNANCE', days: 1 }, `${GOVERNANCE_MODE}<Days>1</Days>`],
            ['COMPLIANCE Days 1', { mode: 'COMPLIANCE', days: 1 }, `${COMPLIANCE_MODE}<Days>1</Days>`],
            ['GOVERNANCE Years 1', { mode: 'GOVERNANCE', years: 1 }, `${GOVERNANCE_MODE}<Years>1</Years>`],
            ['Days 36500, the maximum', { mode: 'GOVERNANCE', days: 36500 }, `${GOVERNANCE_MODE}<Days>36500</Days>`],
            ['Years 100, the maximum', { mode: 'GOVERNANCE', years: 100 }, `${GOVERNANCE_MODE}<Years>100</Years>`],
        ];
        for (const [name, config, retention] of accepted) {
            it(`should accept ${name}`, async () => {
                await putOk(bucket, config, expectedConfig(rule(retention)));
            });
        }

        it('should replace the previous rule', async () => {
            await putOk(
                bucket,
                { mode: 'GOVERNANCE', days: 1 },
                expectedConfig(rule(`${GOVERNANCE_MODE}<Days>1</Days>`)),
            );
            await putOk(
                bucket,
                { mode: 'GOVERNANCE', years: 2 },
                expectedConfig(rule(`${GOVERNANCE_MODE}<Years>2</Years>`)),
            );
        });

        it('should remove the rule when Enabled is sent without a Rule', async () => {
            await putOk(
                bucket,
                { mode: 'GOVERNANCE', days: 3 },
                expectedConfig(rule(`${GOVERNANCE_MODE}<Days>3</Days>`)),
            );
            await putOk(bucket, {}, expectedConfig(''));
        });
    });

    describe('PutObjectLockConfiguration: invalid configurations', () => {
        let bucket;
        beforeEach(async () => {
            bucket = await createLockBucket('invalid');
        });

        async function refused(config, status, code) {
            await putBaseline(bucket);
            expectStatus(await putLockConfig(bucket, config), status, code);
            await expectBaseline(bucket);
        }

        // The last column is the S3C ticket of a known gap: the test then runs on AWS only.
        const cases = [
            ['Days and Years both', { mode: 'GOVERNANCE', days: 1, years: 1 }, 400, 'MalformedXML'],
            ['Mode without period', { mode: 'GOVERNANCE' }, 400, 'InvalidRequest', 'S3C-11795'],
            ['Days without Mode', { days: 1 }, 400, 'MalformedXML'],
            ['Years without Mode', { years: 1 }, 400, 'MalformedXML'],
            ['Days 0', { mode: 'GOVERNANCE', days: 0 }, 400, 'InvalidArgument'],
            ['Days -1', { mode: 'GOVERNANCE', days: -1 }, 400, 'InvalidArgument'],
            ['Days 1.5', { mode: 'GOVERNANCE', days: '1.5' }, 400, 'MalformedXML', 'S3C-11795'],
            ['Days abc', { mode: 'GOVERNANCE', days: 'abc' }, 400, 'MalformedXML'],
            ['Days empty', { mode: 'GOVERNANCE', days: '' }, 400, 'InvalidArgument', 'S3C-11795'],
            ['Days 36501 (over max)', { mode: 'GOVERNANCE', days: 36501 }, 400, 'InvalidArgument'],
            ['Years 0', { mode: 'GOVERNANCE', years: 0 }, 400, 'InvalidArgument'],
            ['Years empty', { mode: 'GOVERNANCE', years: '' }, 400, 'InvalidArgument', 'S3C-11795'],
            ['Years 101 (over max)', { mode: 'GOVERNANCE', years: 101 }, 400, 'InvalidArgument'],
            ['Mode lowercase governance', { mode: 'governance', days: 1 }, 400, 'MalformedXML'],
            ['Mode FOO', { mode: 'FOO', days: 1 }, 400, 'MalformedXML'],
            ['Mode empty', { mode: '', days: 1 }, 400, 'MalformedXML'],
            [
                'ObjectLockEnabled missing, with Rule',
                { enabled: null, mode: 'GOVERNANCE', days: 1 },
                400,
                'MalformedXML',
            ],
            ['ObjectLockEnabled missing, no Rule', { enabled: null }, 400, 'MalformedXML'],
            ['ObjectLockEnabled Disabled', { enabled: 'Disabled' }, 400, 'MalformedXML'],
            ['ObjectLockEnabled lowercase enabled', { enabled: 'enabled' }, 400, 'MalformedXML'],
            ['ObjectLockEnabled empty', { enabled: '' }, 400, 'MalformedXML'],
            ['empty <Rule/>', withRaw(`${ENABLED}<Rule/>`), 400, 'MalformedXML'],
            ['empty <DefaultRetention/>', withRaw(`${ENABLED}<Rule><DefaultRetention/></Rule>`), 400, 'MalformedXML'],
            ['malformed XML (unclosed root)', { raw: `${LOCK_CONFIG_OPEN}${ENABLED}` }, 400, 'MalformedXML'],
            ['extra unknown element in root', withRaw(`${ENABLED}<Foo>x</Foo>`), 400, 'MalformedXML', 'S3C-11795'],
            [
                'extra unknown element in DefaultRetention',
                withDefaultRetention(`${GOVERNANCE_MODE}<Days>1</Days><Foo>x</Foo>`),
                400,
                'MalformedXML',
                'S3C-11795',
            ],
        ];
        for (const [name, config, status, code, gap] of cases) {
            const test = gap ? itSkipOnS3C : it;
            test(`should refuse ${name} with ${status} ${code} and keep the previous config`, async () => {
                await refused(config, status, code);
            });
        }
    });

    describe('PutObjectLockConfiguration: namespace', () => {
        let bucket;
        beforeEach(async () => {
            bucket = await createLockBucket('odd');
        });

        it('should accept a body without xmlns on the root', async () => {
            await putOk(
                bucket,
                { raw: `<ObjectLockConfiguration>${ENABLED}</ObjectLockConfiguration>` },
                expectedConfig(''),
            );
        });
    });

    describe('PutObjectLockConfiguration: integrity headers', () => {
        let bucket;
        const body = lockConfigXml({ mode: 'GOVERNANCE', days: 2 });
        const rawPut = (headers, md5) =>
            req({ method: 'PUT', bucket, query: { 'object-lock': '' }, body, md5, headers });
        beforeEach(async () => {
            bucket = await createLockBucket('integ');
        });

        // S3C-11796: S3C accepts the request without Content-MD5.
        itSkipOnS3C('should refuse a request without Content-MD5 or checksum with 400 InvalidRequest', async () => {
            await putBaseline(bucket);
            expectStatus(await rawPut({}, false), 400, 'InvalidRequest');
            await expectBaseline(bucket);
        });

        it('should refuse a Content-MD5 of another body with 400 BadDigest', async () => {
            await putBaseline(bucket);
            expectStatus(await rawPut({ 'content-md5': md5('other') }, true), 400, 'BadDigest');
            await expectBaseline(bucket);
        });

        it('should refuse a Content-MD5 that is not 16 bytes in base64 with 400 InvalidDigest', async () => {
            await putBaseline(bucket);
            expectStatus(await rawPut({ 'content-md5': 'abc' }, true), 400, 'InvalidDigest');
            await expectBaseline(bucket);
        });

        it('should accept x-amz-checksum-crc32 instead of Content-MD5', async () => {
            expectStatus(await rawPut({ 'x-amz-checksum-crc32': crc32b64(body) }, false), 200);
            assert.strictEqual(
                normalize((await getLockConfig(bucket)).body),
                expectedConfig(rule(`${GOVERNANCE_MODE}<Days>2</Days>`)),
            );
        });

        it('should refuse a wrong x-amz-checksum-crc32 with 400 BadDigest', async () => {
            await putBaseline(bucket);
            expectStatus(await rawPut({ 'x-amz-checksum-crc32': crc32b64('other') }, false), 400, 'BadDigest');
            await expectBaseline(bucket);
        });
    });

    describe('Object Lock configuration: x-amz-expected-bucket-owner', () => {
        let bucket;
        // An account id that owns no bucket here, on AWS or in the CI accounts.
        const OTHER = '111122223333';
        beforeEach(async () => {
            bucket = await createLockBucket('owner');
        });

        // S3C-11796: S3C ignores the header.
        itSkipOnS3C('should refuse PUT with a wrong expected owner with 403 AccessDenied', async () => {
            expectStatus(
                await putLockConfig(bucket, {}, { 'x-amz-expected-bucket-owner': OTHER }),
                403,
                'AccessDenied',
            );
        });

        // S3C-11796: S3C ignores the header.
        itSkipOnS3C('should refuse GET with a wrong expected owner with 403 AccessDenied', async () => {
            expectStatus(await getLockConfig(bucket, { 'x-amz-expected-bucket-owner': OTHER }), 403, 'AccessDenied');
        });
    });
});
