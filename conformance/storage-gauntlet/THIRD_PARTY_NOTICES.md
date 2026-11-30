# Object Storage Protocol Gauntlet & Ecosystem CLI Suites — Third-Party Notices (`conformance/storage-gauntlet/`)

This directory (`conformance/storage-gauntlet/`) enforces the Clean-Room License Firewall defined in [GOVERNANCE.md](../../GOVERNANCE.md) and [`docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md`](../../docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md) (§4).

## Allowed & Prohibited Licenses

- **Allowed SPDX Licenses:** `Apache-2.0`, `MIT`, `MIT-0`, `BSD-3-Clause`
- **Strictly Prohibited:** `AGPL-3.0`, `GPL-*`, `LGPL-*`, `SSPL-*`, `BSL-*`

## Pinned Upstream Repositories

| Upstream Repository | SPDX License | Pinned Commit SHA | Copyright / Attribution | Scope |
|---|---|---|---|---|
| `ceph/s3-tests` (`https://github.com/ceph/s3-tests`) | `MIT` | `5b3987116eca0b4b8fa57d6b10f3db57bab196b6` | Copyright Ceph / S3-Tests Contributors | Edge keys, `ListObjectsV2` pagination/`EncodingType=url`/`StartAfter`/`MaxKeys=0`, multipart out-of-order/overwrite/sparse parts, RFC 9110 conditionals, and byte ranges (`s3_protocol_suite.py`) |
| `versity/versitygw` (`https://github.com/versity/versitygw`) | `Apache-2.0` | `de18cc3e055429698f45d21a52fddd6c393252d7` | Copyright Versity Software, Inc. | S3 `CompleteMultipartUpload` `InvalidPart`/`InvalidPartOrder`, `CopyObject` conditionals, and `416 InvalidRange` `Content-Range` semantics (`s3_protocol_suite.py`) |
| `Azure/Azurite` (`https://github.com/Azure/Azurite`) | `MIT` | `f049fde4517aa76917266dc637ff525f8990210b` | Copyright (c) Microsoft Corporation | AzBlob `PutBlock`/`PutBlockList` (`<Latest>`, `<Uncommitted>`, `<Committed>`), `AppendBlob` preconditions, and Lease state machine transitions (`azblob_compose_suite.py`) |
| `rclone/rclone` (`https://github.com/rclone/rclone`) | `MIT` | `13afa4832ed9182d8163a114eec63fd827eee679` | Copyright (c) Nick Craig-Wood and rclone contributors | Unmodified `rclone sync` and `rclone check --download` cross-bridge S3 ↔ GCS ↔ Azure Blob corpus verification (`run_rclone_torture.sh`) |

---

## Standard License Texts

### MIT License

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

### Apache License 2.0

Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License at <http://www.apache.org/licenses/LICENSE-2.0>. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS", WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.
