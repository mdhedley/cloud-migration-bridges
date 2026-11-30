# Third-Party Crypto Vector Notices (`conformance/vectors/crypto/`)

All cryptographic canonicalization test vectors in this directory are derived exclusively from permissively licensed upstream open-source repositories:

1. **awslabs/aws-c-auth**
   - Repository: https://github.com/awslabs/aws-c-auth
   - Pinned Commit SHA: `f556deacd6e6d9dbf540ff00a9bf383688076874`
   - License: `Apache-2.0`
   - Scope: Official AWS CRT SigV4 signing test suite (`tests/aws-signing-test-suite/v4/`, all 38 test directories in header and presigned-query modes) committed in `aws-sigv4-official.golden.json`.

2. **Azure/Azurite**
   - Repository: https://github.com/Azure/Azurite
   - Pinned Commit SHA: `f049fde4517aa76917266dc637ff525f8990210b`
   - License: `MIT`
   - Scope: Azure Storage SharedKey, SharedKeyLite, Account SAS, Blob/Queue/Table Service SAS, and User-Delegation SAS canonical string-to-sign rules across `sv=2019-02-02` through `sv=2026-04-06` (`src/{blob,common,queue,table}/authentication/`) committed in `azure-sas-sharedkey.golden.json`.
