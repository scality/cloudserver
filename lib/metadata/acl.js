const { errors } = require('arsenal');

const getReplicationInfo = require('../api/apiUtils/object/getReplicationInfo');
const bumpMicroVersionId = require('../api/apiUtils/object/bumpMicroVersionId');
const aclUtils = require('../utilities/aclUtils');
const constants = require('../../constants');
const metadata = require('../metadata/wrapper');
const vault = require('../auth/vault');
const { config } = require('../Config');

const acl = {
    addACL(bucket, addACLParams, log, cb) {
        log.trace('updating bucket acl in metadata');
        bucket.setFullAcl(addACLParams);
        metadata.updateBucket(bucket.getName(), bucket, log, cb);
    },

    /**
     * returns true if the specified ACL grant is unchanged
     * @param {string} grant name of the grant
     * @param {object} oldAcl old acl config
     * @param {object} newAcl new acl config
     * @returns {bool} is the grant the same
     */
    _aclGrantDidNotChange(grant, oldAcl, newAcl) {
        if (grant === 'Canned') {
            return oldAcl.Canned === newAcl.Canned;
        }
        /**
         * An ACL grant is in form of an array of strings
         * An ACL grant is considered unchanged when both the old and new one
         * contain the same number of elements, and all elements from one
         * grant are incuded in the other grant
         */
        return (
            oldAcl[grant].length === newAcl[grant].length && oldAcl[grant].every(value => newAcl[grant].includes(value))
        );
    },

    addObjectACL(bucket, objectKey, objectMD, addACLParams, params, log, cb) {
        log.trace('updating object acl in metadata');
        const isAclUnchanged =
            Object.keys(objectMD.acl).length === Object.keys(addACLParams).length &&
            Object.keys(objectMD.acl).every(grant => this._aclGrantDidNotChange(grant, objectMD.acl, addACLParams));
        if (!isAclUnchanged) {
            /* eslint-disable no-param-reassign */
            objectMD.acl = addACLParams;
            objectMD.originOp = 's3:ObjectAcl:Put';

            // Rebuild replication info from the current bucket config to
            // pick up any new destinations. On a CRR destination backbeat
            // uses IAM role-based auth. On a cloud destination the
            // credentials live in the location configuration (cloud,
            // including scality-to-scality via stored S3 creds), and ACL
            // replication is not supported: we preserve the existing
            // status instead of resetting to PENDING.
            // We check the location type, not the backend role: in the old
            // format a backend has no role.
            const hasDestRole = b => !getReplicationInfo.isCloudSite(config, b.site);
            const sameBackend = (a, b) => a.site === b.site && a.destination === b.destination && a.role === b.role;

            const replicationInfo = getReplicationInfo({
                s3config: config,
                objKey: objectKey,
                bucketMD: bucket,
                isMD: true,
            });
            if (replicationInfo && replicationInfo.backends.some(hasDestRole)) {
                const backends = replicationInfo.backends
                    .map(b => {
                        if (hasDestRole(b)) {
                            return b;
                        }
                        return objectMD.replicationInfo.backends.find(e => sameBackend(e, b));
                    })
                    .filter(Boolean);

                objectMD.replicationInfo = {
                    ...objectMD.replicationInfo,
                    ...replicationInfo,
                    backends,
                };
                bumpMicroVersionId(objectMD);
            }

            return metadata.putObjectMD(bucket.getName(), objectKey, objectMD, params, log, cb);
        }
        return cb();
    },

    parseAclFromHeaders(params, cb) {
        const headers = params.headers;
        const resourceType = params.resourceType;
        const currentResourceACL = params.acl;
        const log = params.log;
        const resourceACL = {
            Canned: '',
            FULL_CONTROL: [],
            WRITE: [],
            WRITE_ACP: [],
            READ: [],
            READ_ACP: [],
        };
        let validCannedACL = [];
        if (resourceType === 'bucket') {
            validCannedACL = [
                'private',
                'public-read',
                'public-read-write',
                'authenticated-read',
                'log-delivery-write',
            ];
        } else if (resourceType === 'object') {
            validCannedACL = [
                'private',
                'public-read',
                'public-read-write',
                'authenticated-read',
                'bucket-owner-read',
                'bucket-owner-full-control',
            ];
        }

        // parse canned acl
        if (headers['x-amz-acl']) {
            const newCannedACL = headers['x-amz-acl'];
            if (validCannedACL.indexOf(newCannedACL) > -1) {
                resourceACL.Canned = newCannedACL;
                return cb(null, resourceACL);
            }
            return cb(errors.InvalidArgument);
        }

        // parse grant headers
        const grantReadHeader = aclUtils.parseGrant(headers['x-amz-grant-read'], 'READ');
        let grantWriteHeader = [];
        if (resourceType === 'bucket') {
            grantWriteHeader = aclUtils.parseGrant(headers['x-amz-grant-write'], 'WRITE');
        }
        const grantReadACPHeader = aclUtils.parseGrant(headers['x-amz-grant-read-acp'], 'READ_ACP');
        const grantWriteACPHeader = aclUtils.parseGrant(headers['x-amz-grant-write-acp'], 'WRITE_ACP');
        const grantFullControlHeader = aclUtils.parseGrant(headers['x-amz-grant-full-control'], 'FULL_CONTROL');
        // AWS accepts a canonical id in upper case and stores it in lower case.
        // The permission checks compare ids in lower case, so we do the same.
        const allGrantHeaders = []
            .concat(grantReadHeader, grantWriteHeader, grantReadACPHeader, grantWriteACPHeader, grantFullControlHeader)
            .filter(item => item !== undefined)
            .map(item =>
                item.userIDType.toLowerCase() === 'id' ? { ...item, identifier: item.identifier.toLowerCase() } : item,
            );
        if (allGrantHeaders.length === 0) {
            return cb(null, currentResourceACL);
        }

        const usersIdentifiedByEmail = allGrantHeaders.filter(
            it => it && it.userIDType.toLowerCase() === 'emailaddress',
        );
        const usersIdentifiedByGroup = allGrantHeaders.filter(item => item && item.userIDType.toLowerCase() === 'uri');
        const justEmails = usersIdentifiedByEmail.map(item => item.identifier);
        const validGroups = [constants.allAuthedUsersId, constants.publicId, constants.logId];

        for (let i = 0; i < usersIdentifiedByGroup.length; i++) {
            if (validGroups.indexOf(usersIdentifiedByGroup[i].identifier) < 0) {
                return cb(errors.InvalidArgument);
            }
        }
        const usersIdentifiedByID = allGrantHeaders.filter(item => item && item.userIDType.toLowerCase() === 'id');
        // The permission checks read the id http://acs.amazonaws.com/groups/global/AllUsers
        // as the AllUsers group, so we accept only canonical ids.
        if (usersIdentifiedByID.some(user => !aclUtils.isValidCanonicalId(user.identifier))) {
            return cb(errors.InvalidArgument);
        }
        // TODO: Consider whether want to verify with Vault
        // whether canonicalID is associated with existing
        // account before adding to ACL

        // If have to lookup canonicalID's do that asynchronously
        // then add grants to bucket
        if (justEmails.length > 0) {
            vault.getCanonicalIds(justEmails, log, (err, results) => {
                if (err) {
                    return cb(err);
                }
                const reconstructedUsersIdentifiedByEmail = aclUtils.reconstructUsersIdentifiedByEmail(
                    results,
                    usersIdentifiedByEmail,
                );
                const allUsers = [].concat(
                    reconstructedUsersIdentifiedByEmail,
                    usersIdentifiedByGroup,
                    usersIdentifiedByID,
                );
                const revisedACL = aclUtils.sortHeaderGrants(allUsers, resourceACL);
                return cb(null, revisedACL);
            });
        } else {
            // If don't have to look up canonicalID's just sort grants
            // and add to bucket
            const revisedACL = aclUtils.sortHeaderGrants(allGrantHeaders, resourceACL);
            return cb(null, revisedACL);
        }
        return undefined;
    },
};

module.exports = acl;
