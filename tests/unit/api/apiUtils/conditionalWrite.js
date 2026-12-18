const assert = require('assert');
const sinon = require('sinon');

const { config } = require('../../../../lib/Config');
const metadata = require('../../../../lib/metadata/wrapper');
const {
    getConditionalWrite,
    checkConditionalWrite,
    conditionalPutOptions,
    isConditionalRejection,
} = require('../../../../lib/api/apiUtils/object/conditionalWrite');
const { errors } = require('@scality/arsenal');

const etagA = '9b2cf535f27731c974343645a3985328';
const etagB = '3c6e0b8a9c15224a8228b9a98ca1531d';

function request(headers) {
    return { headers };
}

describe('conditionalWrite', () => {
    beforeEach(() => {
        sinon.stub(metadata, 'supportsConditionalPut').returns(true);
    });

    afterEach(() => sinon.restore());

    describe('getConditionalWrite', () => {
        it('getConditionalWrite should return null without conditional headers', () => {
            assert.deepStrictEqual(getConditionalWrite(request({}), false), { conditionalWrite: null });
        });

        it('getConditionalWrite should return null when conditionalWrites is disabled', () => {
            sinon.stub(config, 'conditionalWrites').value({ enabled: false });
            const res = getConditionalWrite(request({ 'if-none-match': '*', 'if-match': '*' }), true);
            assert.deepStrictEqual(res, { conditionalWrite: null });
        });

        it('getConditionalWrite should accept If-None-Match star', () => {
            assert.deepStrictEqual(getConditionalWrite(request({ 'if-none-match': ' * ' }), false), {
                conditionalWrite: { ifNoneMatch: true },
            });
        });

        it('getConditionalWrite should refuse another If-None-Match value with NotImplemented', () => {
            const res = getConditionalWrite(request({ 'if-none-match': `"${etagA}"` }), false);
            assert(res.error && res.error.is.NotImplemented);
            assert.strictEqual(res.error.description, 'If-None-Match on a write only supports the value *');
        });

        it('getConditionalWrite should refuse If-Match star with NotImplemented', () => {
            for (const value of ['*', `"${etagA}", *`]) {
                const res = getConditionalWrite(request({ 'if-match': value }), false);
                assert(res.error && res.error.is.NotImplemented, value);
                assert.strictEqual(res.error.description, 'If-Match on a write does not support the value *');
            }
        });

        it('getConditionalWrite should parse quoted, unquoted and listed ETags and drop weak ones', () => {
            const res = getConditionalWrite(request({ 'if-match': `"${etagA}", ${etagB} , W/"weak"` }), false);
            assert.deepStrictEqual(res, { conditionalWrite: { ifMatch: [etagA, etagB] } });
            const weakOnly = getConditionalWrite(request({ 'if-match': 'W/"weak"' }), false);
            assert.deepStrictEqual(weakOnly, { conditionalWrite: { ifMatch: [] } });
        });

        it('getConditionalWrite should refuse x-scal-s3-version-id with NotImplemented', () => {
            const res = getConditionalWrite(request({ 'if-none-match': '*' }), true);
            assert(res.error && res.error.is.NotImplemented);
            assert.strictEqual(res.error.description, 'Conditional writes are not supported with x-scal-s3-version-id');
        });

        it('getConditionalWrite should refuse with NotImplemented when the backend lacks support', () => {
            metadata.supportsConditionalPut.returns(false);
            const res = getConditionalWrite(request({ 'if-match': `"${etagA}"` }), false);
            assert(res.error && res.error.is.NotImplemented);
            assert.strictEqual(res.error.description, 'Conditional writes are not supported by the metadata backend');
        });
    });

    describe('checkConditionalWrite', () => {
        const live = { 'content-md5': etagA };
        const marker = { 'isDeleteMarker': true, 'content-md5': etagA };

        it('checkConditionalWrite should follow the table for If-None-Match', () => {
            const cond = { ifNoneMatch: true };
            assert.strictEqual(checkConditionalWrite(cond, undefined), null);
            assert.strictEqual(checkConditionalWrite(cond, null), null);
            assert(checkConditionalWrite(cond, live).is.PreconditionFailed);
            assert.strictEqual(checkConditionalWrite(cond, marker), null);
        });

        it('checkConditionalWrite should follow the table for If-Match', () => {
            assert.strictEqual(checkConditionalWrite({ ifMatch: [etagA] }, live), null);
            assert.strictEqual(checkConditionalWrite({ ifMatch: [etagB, etagA] }, live), null);
            assert(checkConditionalWrite({ ifMatch: [etagB] }, live).is.PreconditionFailed);
            assert(checkConditionalWrite({ ifMatch: [] }, live).is.PreconditionFailed);
            assert(checkConditionalWrite({ ifMatch: [etagA] }, undefined).is.NoSuchKey);
            assert(checkConditionalWrite({ ifMatch: [etagA] }, marker).is.NoSuchKey);
        });

        it('checkConditionalWrite should fail when both headers are present', () => {
            const cond = { ifNoneMatch: true, ifMatch: [etagA] };
            assert(checkConditionalWrite(cond, undefined).is.NoSuchKey);
            assert(checkConditionalWrite(cond, live).is.PreconditionFailed);
            assert(checkConditionalWrite({ ifNoneMatch: true, ifMatch: [etagB] }, live).is.PreconditionFailed);
        });
    });

    describe('conditionalPutOptions and isConditionalRejection', () => {
        it('conditionalPutOptions should give the matched content-md5 or the star', () => {
            const live = { 'content-md5': etagA };
            assert.deepStrictEqual(conditionalPutOptions({ ifNoneMatch: true }, undefined), { ifNoneMatch: '*' });
            assert.deepStrictEqual(conditionalPutOptions({ ifMatch: [etagB, etagA] }, live), { ifMatch: etagA });
            assert.deepStrictEqual(conditionalPutOptions({ ifMatch: [etagB] }, live), { ifMatch: etagB });
            assert.deepStrictEqual(conditionalPutOptions({ ifMatch: [] }, live), { ifMatch: '' });
            assert.deepStrictEqual(conditionalPutOptions({ ifMatch: [etagB] }, undefined), { ifMatch: etagB });
        });

        it('isConditionalRejection should only accept the three rejections of the backend', () => {
            assert.strictEqual(isConditionalRejection(errors.PreconditionFailed), true);
            assert.strictEqual(isConditionalRejection(errors.ConditionalRequestConflict), true);
            assert.strictEqual(isConditionalRejection(errors.NoSuchKey), true);
            assert.strictEqual(isConditionalRejection(errors.InternalError), false);
            assert.strictEqual(isConditionalRejection(null), false);
        });
    });
});
