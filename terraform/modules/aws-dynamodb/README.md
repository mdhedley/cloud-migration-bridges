# `aws-dynamodb` Terraform Module

Provision backing Cloud Firestore Enterprise (default), Cloud Spanner, or Cloud Bigtable storage, least-privilege IAM, Data Access Audit Logs, and Stage 1/2/3 wiring for the `aws-dynamodb` bridge (`:8081`).

## Usage

```hcl
module "orders_ddb" {
  source = "../modules/aws-dynamodb"

  project_id      = "prod-commerce-gcp"
  region          = "us-central1"
  name_prefix     = "orders"
  backend_profile = "firestore-native"
  tables = [
    {
      name          = "Orders"
      hash_key      = "PK"
      range_key     = "SK"
      ttl_attribute = "ttl"
      stream_enabled = true
      global_secondary_indexes = [
        { name = "GSI1", hash_key = "GSI1PK", range_key = "GSI1SK" }
      ]
    }
  ]
}
```
