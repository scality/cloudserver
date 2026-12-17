const { PassThrough } = require('stream');
const async = require('async');
const { jsutil } = require('@scality/arsenal');

const { data } = require('../../../data/wrapper');
const ChecksumWritable = require('../../../auth/streamingV4/ChecksumWritable');

/**
 * Sequentially GET the ordered source `dataLocator` parts into a single
 * readable stream, reading them in order through `data.get`. Returns the
 * PassThrough immediately; consumers should pipe it onward and observe
 * `error` for any read failure along the way.
 *
 * @param {Array} dataLocator - ordered source parts
 * @param {object} log - request logger
 * @return {PassThrough}
 */
function buildSourcePartsStream(dataLocator, log) {
    const passthrough = new PassThrough();
    const wrapErr = (err, part) =>
        Object.assign(err, {
            copyPart: { key: part.key, dataStoreName: part.dataStoreName, dataStoreType: part.dataStoreType },
        });
    async.eachSeries(
        dataLocator,
        (part, cb) => {
            const done = jsutil.once(cb);
            // Azure's data.get writes the part into the writable it is given.
            // It hands back that writable, or the stream that decrypts it when
            // the part is encrypted.
            const response = part.dataStoreType === 'azure' ? new PassThrough() : null;
            return data.get(part, response, log, (err, partStream) => {
                if (err) {
                    return done(wrapErr(err, part));
                }
                partStream.once('error', err => done(wrapErr(err, part)));
                partStream.once('end', () => done());
                partStream.pipe(passthrough, { end: false });
                return undefined;
            });
        },
        err => {
            if (err) {
                passthrough.destroy(err);
            } else {
                passthrough.end();
            }
        },
    );
    return passthrough;
}

/**
 * Compute the checksum of the (range-adjusted) source bytes by streaming them
 * through a ChecksumWritable sink. An empty `dataLocator` ends the stream
 * immediately, yielding the empty-input digest.
 *
 * @param {Array} dataLocator - ordered source parts
 * @param {string} algorithm - lowercase checksum algorithm name
 * @param {object} log - request logger
 * @param {function} cb - cb(err, { algorithm, value })
 * @return {undefined}
 */
function computeChecksumFromDataLocator(dataLocator, algorithm, log, cb) {
    const onceCb = jsutil.once(cb);
    const sourceStream = buildSourcePartsStream(dataLocator || [], log);
    const checksumSink = new ChecksumWritable(algorithm, log);
    sourceStream.once('error', err => {
        checksumSink.destroy(err);
        onceCb(err);
    });
    checksumSink.once('error', onceCb);
    checksumSink.once('finish', () => onceCb(null, { algorithm, value: checksumSink.digest }));
    sourceStream.pipe(checksumSink);
}

module.exports = { buildSourcePartsStream, computeChecksumFromDataLocator };
