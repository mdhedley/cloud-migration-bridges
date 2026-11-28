# Azure Cosmos DB NoSQL & Azure Table Storage Bridge (`azure-cosmos-nosql`)

Composable Terraform module wrapping `../_shared` for `02-azure-cosmos-nosql` (`:8082`).

- **Empty Plan by Default**: With `databases = {}` and `tables = []`, zero database/table DDL resources are created and no cloud authentication is required.
- **Exact Collection Naming**: Firestore TTL and composite index resources target exact Cosmos container names (for example `orders`, never `shop__orders`) so Stage 1, Stage 2 SDKs, and Stage 3 native code operate on identical collection paths.
- **Multi-Backend Support**: Supports `firestore-native` (default), `cloud-spanner`, and `cloud-bigtable` with least-privilege IAM bindings.
