# Third-Party Notices

`cloud-migration-bridges` is licensed under the [Apache License 2.0](LICENSE).

Portions of the clean-room query, expression, and filter conformance corpus under [`conformance/queries/`](conformance/queries/README.md) incorporate normalized test inputs derived exclusively from permissively licensed upstream open-source test suites (`Apache-2.0` and `MIT`), in strict compliance with the clean-room license firewall in [GOVERNANCE.md](GOVERNANCE.md).

No copyleft (`GPL`, `AGPL-3.0`) or source-available (`SSPL`, `BSL`) test suites are used anywhere in this repository.

## Pinned Upstream Conformance Sources

| Upstream Repository | SPDX License | Pinned Commit SHA | Copyright / Attribution | Target DSL(s) |
|---|---|---|---|---|
| `partiql/partiql-tests` (`https://github.com/partiql/partiql-tests`) | `Apache-2.0` | `008eacc7558fa1907b0eb8a4d5706924ce93d258` | Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved. | `ddb-partiql`, `cosmos-sql` |
| `aws/event-ruler` (`https://github.com/aws/event-ruler`) | `Apache-2.0` | `a413c571262d53639667ebe22531d7066840a86e` | Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved. | `sns-eventbridge-pattern` |
| `architect/dynalite` (`https://github.com/architect/dynalite`) | `Apache-2.0` | `c5e5b46ef5e51e7d907411c001db7839dd146088` | Copyright Architect / Dynalite contributors | `ddb-expr` |
| `getmoto/moto` (`https://github.com/getmoto/moto`) | `Apache-2.0` | `26ba942ceab649d08db4d5da12fe8e812aef93cc` | Copyright Steve Pulec and Moto Contributors | `ddb-expr`, `ddb-partiql`, `sns-eventbridge-pattern` |
| `vercel/cosmosdb-query` (`https://github.com/vercel/cosmosdb-query`) | `MIT` | `515088aa8e1714ac1c4ad4f741bd98423cb4bf6f` | Copyright (c) 2021 Vercel, Inc. | `cosmos-sql` |
| `Azure/azure-sdk-for-net` (`https://github.com/Azure/azure-sdk-for-net`) | `MIT` | `e9596a30f5c9c262db634085553c2426d25cce6d` | Copyright (c) 2015 Microsoft | `table-odata` |
| `Azure/azure-cosmos-dotnet-v3` (`https://github.com/Azure/azure-cosmos-dotnet-v3`) | `MIT` | `a31010044dedd847b82bd24618b2f144b0172daf` | Copyright (c) Microsoft Corporation. All Rights Reserved. | `cosmos-sql`, `cosmos-patch` |

See [`conformance/queries/THIRD_PARTY_NOTICES.md`](conformance/queries/THIRD_PARTY_NOTICES.md) for per-repository scope, license texts, and importer enforcement details.

## Polyglot Conformance Framework Dependencies (`conformance/frameworks/`)

The Layer 2 polyglot ORM & framework conformance suite (`conformance/frameworks/`) pulls only permissively licensed (`Apache-2.0`, `MIT`, `BSD-3-Clause`) open-source frameworks:

| Framework / Package | Version | SPDX License | Upstream Repository | Copyright / Attribution |
|---|---|---|---|---|
| `io.awspring.cloud:spring-cloud-aws-dependencies` | `3.4.2` | `Apache-2.0` | `https://github.com/awspring/spring-cloud-aws` | Copyright Spring Cloud AWS authors |
| `com.azure.spring:spring-cloud-azure-dependencies` | `5.25.0` | `MIT` | `https://github.com/Azure/azure-sdk-for-java` | Copyright Microsoft Corporation |
| `MassTransit` / `MassTransit.AmazonSQS` / `MassTransit.Azure.ServiceBus.Core` | `8.4.1` (`< 9.0.0`) | `Apache-2.0` | `https://github.com/MassTransit/MassTransit` | Copyright Chris Patterson et al. |

## Cryptographic Canonicalization Vectors (`conformance/vectors/crypto/`)

- **awslabs/aws-c-auth** (`Apache-2.0`)
  - Repository: `https://github.com/awslabs/aws-c-auth`
  - Commit SHA: `f556deacd6e6d9dbf540ff00a9bf383688076874`
  - Imported Path: `tests/aws-signing-test-suite/v4/` (all 38 test directories, header & presigned-query modes) -> `conformance/vectors/crypto/aws-sigv4-official.golden.json`

- **Azure/Azurite** (`MIT`)
  - Repository: `https://github.com/Azure/Azurite`
  - Commit SHA: `f049fde4517aa76917266dc637ff525f8990210b`
  - Reference Scope: `src/{blob,common,queue,table}/authentication/` (`SharedKey`, `SharedKeyLite`, Account SAS, Blob/Queue/Table Service SAS, and User-Delegation SAS across `sv=2019-02-02`..`2026-04-06`) -> `conformance/vectors/crypto/azure-sas-sharedkey.golden.json`

See [`conformance/vectors/crypto/THIRD_PARTY_NOTICES.md`](conformance/vectors/crypto/THIRD_PARTY_NOTICES.md) for full details.

## Serverless Event-Envelope & ASL Corpus (`conformance/asl-and-events/`)

The clean-room serverless event-envelope and Step Functions ASL conformance corpus under [`conformance/asl-and-events/`](conformance/asl-and-events/README.md) uses only permissively licensed (`MIT-0`, `Apache-2.0`, `MIT`) upstream sources and official SDK handler type packages:

| Upstream Repository / Package | SPDX License | Pinned Commit SHA / Version | Copyright / Attribution | Scope |
|---|---|---|---|---|
| `aws-powertools/powertools-lambda-python` (`https://github.com/aws-powertools/powertools-lambda-python`) | `MIT-0` | `0bbc252e8bebba15057e3a7e9dff73fb6e6725ec` | Copyright 2019 Amazon.com, Inc. or its affiliates. All Rights Reserved. | `tests/events/*.json` event-envelope fixtures |
| `aws-powertools/powertools-lambda-typescript` (`https://github.com/aws-powertools/powertools-lambda-typescript`) | `MIT-0` | `afc9daacf1bdd3f44973bb000652ca4c6da08b19` | Copyright 2021 Amazon.com, Inc. or its affiliates. All Rights Reserved. | TypeScript Lambda event parser schema reference |
| `aws-powertools/powertools-lambda-java` (`https://github.com/aws-powertools/powertools-lambda-java`) | `MIT-0` | `16f8e71a83aaa23c29e509549557a2ffb703edb7` | Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved. | Java Lambda event serialization schema reference |
| `aws-powertools/powertools-lambda-dotnet` (`https://github.com/aws-powertools/powertools-lambda-dotnet`) | `MIT-0` | `75edaa33b1513c5d7e8e20fca7577a20b99c9a71` | Copyright 2019 Amazon.com, Inc. or its affiliates. All Rights Reserved. | .NET Lambda event serialization schema reference |
| `aws/aws-lambda-go` (`https://github.com/aws/aws-lambda-go`) | `Apache-2.0` | `41118539f90fa1989458560031d82a16b3686722` | Copyright 2017 Amazon.com, Inc. or its affiliates. All Rights Reserved. | `events/testdata/*.json` event-envelope fixtures & `aws-lambda-go/events` |
| `aws-samples/aws-stepfunctions-examples` (`https://github.com/aws-samples/aws-stepfunctions-examples`) | `MIT-0` | `88855b62216b71d45ec7a3fd1e8ec44ff5f0d683` | Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved. | Step Functions ASL state machine corpus (`asl/*.asl.json`) |
| `com.amazonaws:aws-lambda-java-events` / `aws-lambda-java-serialization` | `Apache-2.0` | `3.14.0` / `1.1.5` | Copyright Amazon.com, Inc. or its affiliates. | Java official event types & `LambdaEventSerializers` |
| `Amazon.Lambda.*` / `Microsoft.Azure.Functions.Worker` / `Azure.Messaging.ServiceBus` | `Apache-2.0` / `MIT` | `2.x–7.x` | Copyright Amazon.com, Inc. / Microsoft Corporation | .NET official Lambda & Azure Functions Isolated Worker event types |

See [`conformance/asl-and-events/THIRD_PARTY_NOTICES.md`](conformance/asl-and-events/THIRD_PARTY_NOTICES.md) for full details and license texts.

## Object Storage Protocol Gauntlet & Ecosystem CLI Suites (`conformance/storage-gauntlet/`)

The clean-room object storage protocol gauntlet and ecosystem CLI torture suites under [`conformance/storage-gauntlet/`](conformance/storage-gauntlet/README.md) derive test cases exclusively from permissively licensed (`MIT`, `Apache-2.0`) upstream open-source storage conformance suites and CLI tools:

| Upstream Repository | SPDX License | Pinned Commit SHA | Copyright / Attribution | Scope |
|---|---|---|---|---|
| `ceph/s3-tests` (`https://github.com/ceph/s3-tests`) | `MIT` | `5b3987116eca0b4b8fa57d6b10f3db57bab196b6` | Copyright Ceph / S3-Tests Contributors | S3 edge-key, multipart, `ListObjectsV2`, RFC 9110 conditional, and byte-range semantics |
| `versity/versitygw` (`https://github.com/versity/versitygw`) | `Apache-2.0` | `de18cc3e055429698f45d21a52fddd6c393252d7` | Copyright Versity Software, Inc. | S3 multipart ordering, `InvalidPart`/`InvalidPartOrder`, and `416 Content-Range` parity |
| `Azure/Azurite` (`https://github.com/Azure/Azurite`) | `MIT` | `f049fde4517aa76917266dc637ff525f8990210b` | Copyright (c) Microsoft Corporation | Azure Blob `PutBlock`/`PutBlockList`, `AppendBlob` preconditions, and Lease state machine |
| `rclone/rclone` (`https://github.com/rclone/rclone`) | `MIT` | `e982ff36668f5130d94b4f70409babb3d964df42` | Copyright (c) Nick Craig-Wood and rclone contributors | Stock `rclone sync` / `rclone check --download` dual-bridge interoperability torture |

See [`conformance/storage-gauntlet/THIRD_PARTY_NOTICES.md`](conformance/storage-gauntlet/THIRD_PARTY_NOTICES.md) for full details and license texts.

## Unmodified Official Hero Demo References (`examples/hero-demos/`)

The hero demo harnesses under [`examples/hero-demos/`](examples/hero-demos/README.md) clone pinned commits of unmodified official upstream sample repositories at runtime (zero upstream source code is vendored or committed in this repository):

| Upstream Repository | SPDX License | Pinned Commit SHA | Copyright / Attribution | Scope |
|---|---|---|---|---|
| `awsdocs/aws-doc-sdk-examples` (`https://github.com/awsdocs/aws-doc-sdk-examples`) | `Apache-2.0` | `7534a45813c46ea0ea915f150286fc2b7764fd0f` | Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved. | `python/cross_service/dynamodb_item_tracker`, `resources/clients/react/elwing` |
| `Azure-Samples/azure-cosmos-db-sql-api-nodejs-todo-app` (`https://github.com/Azure-Samples/azure-cosmos-db-sql-api-nodejs-todo-app`) | `MIT` | `ee25f0009edbb2585bb37ad5d00f2feed715937d` | Copyright (c) Microsoft Corporation. All rights reserved. | Express + `@azure/cosmos` ToDo web app (`HOST=https://localhost:8082/`) |
| `Azure-Samples/cosmos-db-nosql-nodejs-quickstart` (`https://github.com/Azure-Samples/cosmos-db-nosql-nodejs-quickstart`) | `MIT` | `7e87b44fb7af3a7d333d22443ae22f89f218df1f` | Copyright (c) Microsoft Corporation. All rights reserved. | Fallback Node.js Azure Cosmos DB NoSQL quickstart reference |
