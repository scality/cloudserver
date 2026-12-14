# Object Lock conformance tests

Tests of the S3 Object Lock API. Their expected results come from AWS: every
test passes against AWS.

## Run

Against S3 on `127.0.0.1:8000` (or `$IP`), with the `default` profile of
`aws-node-sdk/lib/json/mem_credentials.json`:

```bash
yarn run ft_object_lock
```

Against AWS, with the `default` profile of `~/.aws/credentials`:

```bash
cd tests/functional/object-lock
AWS_ON_AIR=true npx mocha --timeout 120000 --exit test/
```

## Known S3C gaps

A test that S3C fails today uses `itSkipOnS3C()` instead of `it()`, with the
S3C ticket of the gap in a comment or in the last column of the case table.
It runs against AWS and is skipped against S3C. The PR that fixes the gap
turns it back into `it()`.

To see which gaps are fixed, run everything against S3C:

```bash
OBJECT_LOCK_RUN_GAPS=true yarn run ft_object_lock
```

## Safety on AWS

A COMPLIANCE lock can't be removed by anyone. Keep COMPLIANCE locks under
`MAX_COMPLIANCE_SECONDS` with `compliance()`, and never write an object while
the bucket default rule is COMPLIANCE.
