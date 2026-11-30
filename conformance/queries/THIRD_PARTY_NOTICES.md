# Query Conformance Corpus — Third-Party Notices

This directory (`conformance/queries/`) enforces the Clean-Room License Firewall defined in [GOVERNANCE.md](../../GOVERNANCE.md) and [`docs/architecture/08-platform-drift-and-production-resilience.md`](../../docs/architecture/08-platform-drift-and-production-resilience.md).

## Allowed & Prohibited Licenses

- **Allowed SPDX Licenses:** `Apache-2.0`, `MIT`, `MIT-0`, `BSD-3-Clause`
- **Strictly Prohibited:** `AGPL-3.0`, `GPL-*`, `LGPL-*`, `SSPL-*`, `BSL-*` (for example `scylladb/scylla/tree/master/test/alternator`)

[`import_upstream_suites.py`](import_upstream_suites.py) validates every configured upstream source against the SPDX allowlist and pinned 40-character commit SHA before normalizing any test inputs.

## Pinned Upstream Repositories

### 1. `partiql/partiql-tests`
- **Repository:** `https://github.com/partiql/partiql-tests`
- **SPDX License:** `Apache-2.0`
- **Pinned Commit SHA:** `008eacc7558fa1907b0eb8a4d5706924ce93d258`
- **Copyright:** Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
- **Scope Imported:** Path navigation, 3-valued `MISSING` vs `NULL` propagation, logical/comparison operators, and `IN` / `BETWEEN` / `EXISTS` predicates (`partiql-tests-data/eval/primitives/`).

### 2. `aws/event-ruler`
- **Repository:** `https://github.com/aws/event-ruler`
- **SPDX License:** `Apache-2.0`
- **Pinned Commit SHA:** `a413c571262d53639667ebe22531d7066840a86e`
- **Copyright:** Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
- **Scope Imported:** EventPattern & SNS FilterPolicy matching vectors (`src/test/resources/correctness-cases.json`): `prefix`, `suffix`, `equals-ignore-case`, `wildcard`, `anything-but`, `numeric`, IPv4/IPv6 `cidr`, `exists`, and `$or`.

### 3. `architect/dynalite`
- **Repository:** `https://github.com/architect/dynalite`
- **SPDX License:** `Apache-2.0` (verified in upstream `LICENSE` and `package.json`)
- **Pinned Commit SHA:** `c5e5b46ef5e51e7d907411c001db7839dd146088`
- **Copyright:** Copyright Architect / Dynalite contributors
- **Scope Imported:** DynamoDB `KeyConditionExpression`, `FilterExpression`, `ConditionExpression`, `UpdateExpression`, `ProjectionExpression`, and `ValidationException` edge cases (`test/{query,scan,updateItem,putItem,deleteItem}.js`).

### 4. `getmoto/moto`
- **Repository:** `https://github.com/getmoto/moto`
- **SPDX License:** `Apache-2.0`
- **Pinned Commit SHA:** `26ba942ceab649d08db4d5da12fe8e812aef93cc`
- **Copyright:** Copyright Steve Pulec and Moto Contributors
- **Scope Imported:** DynamoDB expression tokenizer, condition/update expressions, PartiQL statements, and SNS filter policy cases (`tests/test_dynamodb/`, `tests/test_sns/`, `tests/test_events/`).

### 5. `vercel/cosmosdb-query`
- **Repository:** `https://github.com/vercel/cosmosdb-query`
- **SPDX License:** `MIT`
- **Pinned Commit SHA:** `515088aa8e1714ac1c4ad4f741bd98423cb4bf6f`
- **Copyright:** Copyright (c) 2021 Vercel, Inc.
- **Scope Imported:** Cosmos DB SQL `SELECT VALUE`, `JOIN ... IN`, `ARRAY_CONTAINS`, string/type built-ins, `ORDER BY`, `OFFSET LIMIT`, and error cases (`test/*.ts`).

### 6. `Azure/azure-sdk-for-net`
- **Repository:** `https://github.com/Azure/azure-sdk-for-net`
- **SPDX License:** `MIT`
- **Pinned Commit SHA:** `e9596a30f5c9c262db634085553c2426d25cce6d`
- **Copyright:** Copyright (c) 2015 Microsoft
- **Scope Imported:** Azure Data Tables OData `$filter` literal escaping (`'O''Neil'`), `guid'...'`, `datetime'...'`, `X'...'`, and `64L` vectors (`sdk/tables/Azure.Data.Tables/tests/QueryFilterTests.cs`).

### 7. `Azure/azure-cosmos-dotnet-v3`
- **Repository:** `https://github.com/Azure/azure-cosmos-dotnet-v3`
- **SPDX License:** `MIT`
- **Pinned Commit SHA:** `a31010044dedd847b82bd24618b2f144b0172daf`
- **Copyright:** Copyright (c) Microsoft Corporation. All Rights Reserved.
- **Scope Imported:** Cosmos JSON Patch operation semantics (`add`, `set`, `replace`, `remove`, `incr`, `move`, max-10 ops) and SQL query expressions (`Microsoft.Azure.Cosmos/tests/`).

---

## Standard License Texts

### MIT License

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

### Apache License 2.0

Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License at <http://www.apache.org/licenses/LICENSE-2.0>. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.
