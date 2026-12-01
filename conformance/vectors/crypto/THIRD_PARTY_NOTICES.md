# Third-Party Crypto Vector Notices (`conformance/vectors/crypto/`)

All cryptographic canonicalization test vectors in this directory are derived exclusively from permissively licensed upstream open-source repositories:

1. **awslabs/aws-c-auth**
   - Repository: https://github.com/awslabs/aws-c-auth
   - Pinned Commit SHA: `f556deacd6e6d9dbf540ff00a9bf383688076874`
   - License: `Apache-2.0`
   - Copyright: Copyright Amazon.com, Inc. or its affiliates.
   - Scope: Official AWS CRT SigV4 signing test suite (`tests/aws-signing-test-suite/v4/`, all 38 test directories in header and presigned-query modes) committed in `aws-sigv4-official.golden.json`.

2. **Azure/Azurite**
   - Repository: https://github.com/Azure/Azurite
   - Pinned Commit SHA: `f049fde4517aa76917266dc637ff525f8990210b`
   - License: `MIT`
   - Copyright: Copyright (c) Microsoft Corporation
   - Scope: Azure Storage SharedKey, SharedKeyLite, Account SAS, Blob/Queue/Table Service SAS, and User-Delegation SAS canonical string-to-sign rules across `sv=2019-02-02` through `sv=2026-04-06` (`src/{blob,common,queue,table}/authentication/`) committed in `azure-sas-sharedkey.golden.json`.

---

## Standard License Texts

### Apache License 2.0

Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License at <http://www.apache.org/licenses/LICENSE-2.0>. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.

### MIT License

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
