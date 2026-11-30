# Third-Party Notices

`gcp-migration-bridges` is licensed under the [Apache License 2.0](LICENSE).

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
