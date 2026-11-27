# Terraform Bridge Modules (`terraform/modules/`)

Individual bridge Terraform modules will reside in subdirectories (`aws-dynamodb/`, `azure-cosmos-nosql/`, `aws-sqs-sns/`, `azure-servicebus-queues/`, `aws-eventbridge/`, `azure-eventgrid/`, `aws-kinesis/`, `azure-eventhubs/`, `azure-blob-storage/`, `aws-s3-advanced/`, `secrets-config-kms/`, `serverless-runtime-shims/`) following the standardized interface contract documented in [`docs/architecture/03-terraform-and-deployment-topologies.md`](../../docs/architecture/03-terraform-and-deployment-topologies.md).
