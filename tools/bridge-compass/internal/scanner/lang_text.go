package scanner

import (
	"regexp"
	"strings"
)

type patternRule struct {
	Pattern string
	Target  serviceTarget
	Native  bool
}

var sdkAndIaCRules = []patternRule{
	// Category 0: Native GCP (MongoDB/DocumentDB)
	{Pattern: "pymongo", Target: targetNativeMongo, Native: true},
	{Pattern: "MongoClient", Target: targetNativeMongo, Native: true},
	{Pattern: "go.mongodb.org/mongo-driver", Target: targetNativeMongo, Native: true},
	{Pattern: "com.mongodb", Target: targetNativeMongo, Native: true},
	{Pattern: "MongoDB.Driver", Target: targetNativeMongo, Native: true},
	{Pattern: "mongoose", Target: targetNativeMongo, Native: true},
	{Pattern: "aws_docdb_", Target: targetNativeMongo, Native: true},

	// AWS DynamoDB
	{Pattern: "@aws-sdk/client-dynamodb", Target: targetDynamoDB},
	{Pattern: "@aws-sdk/lib-dynamodb", Target: targetDynamoDB},
	{Pattern: "software.amazon.awssdk.services.dynamodb", Target: targetDynamoDB},
	{Pattern: "DynamoDbClient", Target: targetDynamoDB},
	{Pattern: "DynamoDBClient", Target: targetDynamoDB},
	{Pattern: "DynamoDBDocumentClient", Target: targetDynamoDB},
	{Pattern: "DynamoDbAsyncClient", Target: targetDynamoDB},
	{Pattern: "DynamoDbEnhancedClient", Target: targetDynamoDB},
	{Pattern: "Amazon.DynamoDBv2", Target: targetDynamoDB},
	{Pattern: "AmazonDynamoDBClient", Target: targetDynamoDB},
	{Pattern: "aws-sdk-go-v2/service/dynamodb", Target: targetDynamoDB},
	{Pattern: "aws_dynamodb_", Target: targetDynamoDB},
	{Pattern: "AWS::DynamoDB::", Target: targetDynamoDB},

	// Azure Cosmos DB & Table
	{Pattern: "azure.cosmos", Target: targetCosmos},
	{Pattern: "azure.data.tables", Target: targetCosmos},
	{Pattern: "@azure/cosmos", Target: targetCosmos},
	{Pattern: "@azure/data-tables", Target: targetCosmos},
	{Pattern: "com.azure.cosmos", Target: targetCosmos},
	{Pattern: "Microsoft.Azure.Cosmos", Target: targetCosmos},
	{Pattern: "Azure.Data.Tables", Target: targetCosmos},
	{Pattern: "CosmosClient", Target: targetCosmos},
	{Pattern: "TableServiceClient", Target: targetCosmos},
	{Pattern: "TableClient", Target: targetCosmos},
	{Pattern: "azurerm_cosmosdb_", Target: targetCosmos},
	{Pattern: "Microsoft.DocumentDB/databaseAccounts", Target: targetCosmos},

	// AWS SQS & SNS
	{Pattern: "@aws-sdk/client-sqs", Target: targetSQSSNS},
	{Pattern: "@aws-sdk/client-sns", Target: targetSQSSNS},
	{Pattern: "software.amazon.awssdk.services.sqs", Target: targetSQSSNS},
	{Pattern: "software.amazon.awssdk.services.sns", Target: targetSQSSNS},
	{Pattern: "SqsClient", Target: targetSQSSNS},
	{Pattern: "SQSClient", Target: targetSQSSNS},
	{Pattern: "SqsAsyncClient", Target: targetSQSSNS},
	{Pattern: "SnsClient", Target: targetSQSSNS},
	{Pattern: "SNSClient", Target: targetSQSSNS},
	{Pattern: "AmazonSQSClient", Target: targetSQSSNS},
	{Pattern: "AmazonSimpleNotificationServiceClient", Target: targetSQSSNS},
	{Pattern: "aws-sdk-go-v2/service/sqs", Target: targetSQSSNS},
	{Pattern: "aws-sdk-go-v2/service/sns", Target: targetSQSSNS},
	{Pattern: "aws_sqs_", Target: targetSQSSNS},
	{Pattern: "aws_sns_", Target: targetSQSSNS},
	{Pattern: "AWS::SQS::", Target: targetSQSSNS},
	{Pattern: "AWS::SNS::", Target: targetSQSSNS},

	// Azure Service Bus
	{Pattern: "azure.servicebus", Target: targetServiceBus},
	{Pattern: "@azure/service-bus", Target: targetServiceBus},
	{Pattern: "com.azure.messaging.servicebus", Target: targetServiceBus},
	{Pattern: "Azure.Messaging.ServiceBus", Target: targetServiceBus},
	{Pattern: "ServiceBusClient", Target: targetServiceBus},
	{Pattern: "QueueServiceClient", Target: targetServiceBus},
	{Pattern: "QueueClient", Target: targetServiceBus},
	{Pattern: "azurerm_servicebus_", Target: targetServiceBus},
	{Pattern: "Microsoft.ServiceBus/namespaces", Target: targetServiceBus},

	// AWS EventBridge
	{Pattern: "@aws-sdk/client-eventbridge", Target: targetEventBridge},
	{Pattern: "software.amazon.awssdk.services.eventbridge", Target: targetEventBridge},
	{Pattern: "EventBridgeClient", Target: targetEventBridge},
	{Pattern: "AmazonEventBridgeClient", Target: targetEventBridge},
	{Pattern: "aws-sdk-go-v2/service/eventbridge", Target: targetEventBridge},
	{Pattern: "aws_cloudwatch_event_", Target: targetEventBridge},
	{Pattern: "AWS::Events::", Target: targetEventBridge},

	// AWS Kinesis
	{Pattern: "@aws-sdk/client-kinesis", Target: targetKinesis},
	{Pattern: "software.amazon.awssdk.services.kinesis", Target: targetKinesis},
	{Pattern: "KinesisAsyncClient", Target: targetKinesis},
	{Pattern: "KinesisClient", Target: targetKinesis},
	{Pattern: "AmazonKinesisClient", Target: targetKinesis},
	{Pattern: "aws-sdk-go-v2/service/kinesis", Target: targetKinesis},
	{Pattern: "aws_kinesis_", Target: targetKinesis},
	{Pattern: "AWS::Kinesis::", Target: targetKinesis},

	// Azure Event Grid
	{Pattern: "azure.eventgrid", Target: targetEventGrid},
	{Pattern: "@azure/eventgrid", Target: targetEventGrid},
	{Pattern: "com.azure.messaging.eventgrid", Target: targetEventGrid},
	{Pattern: "Azure.Messaging.EventGrid", Target: targetEventGrid},
	{Pattern: "EventGridPublisherClient", Target: targetEventGrid},
	{Pattern: "EventGridConsumerClient", Target: targetEventGrid},
	{Pattern: "EventGridSenderClient", Target: targetEventGrid},
	{Pattern: "EventGridReceiverClient", Target: targetEventGrid},
	{Pattern: "azurerm_eventgrid_", Target: targetEventGrid},
	{Pattern: "Microsoft.EventGrid/", Target: targetEventGrid},

	// Azure Event Hubs
	{Pattern: "azure.eventhub", Target: targetEventHubs},
	{Pattern: "@azure/event-hubs", Target: targetEventHubs},
	{Pattern: "com.azure.messaging.eventhubs", Target: targetEventHubs},
	{Pattern: "Azure.Messaging.EventHubs", Target: targetEventHubs},
	{Pattern: "EventHubProducerClient", Target: targetEventHubs},
	{Pattern: "EventHubConsumerClient", Target: targetEventHubs},
	{Pattern: "EventProcessorClient", Target: targetEventHubs},
	{Pattern: "azurerm_eventhub_", Target: targetEventHubs},
	{Pattern: "Microsoft.EventHub/", Target: targetEventHubs},

	// Azure Blob Storage (AppendBlobClient and PageBlobClient MUST precede BlobClient)
	{Pattern: "azure.storage.blob", Target: targetAzureBlob},
	{Pattern: "@azure/storage-blob", Target: targetAzureBlob},
	{Pattern: "com.azure.storage.blob", Target: targetAzureBlob},
	{Pattern: "Azure.Storage.Blobs", Target: targetAzureBlob},
	{Pattern: "BlobServiceClient", Target: targetAzureBlob},
	{Pattern: "BlobContainerClient", Target: targetAzureBlob},
	{Pattern: "AppendBlobClient", Target: targetAzureBlob},
	{Pattern: "PageBlobClient", Target: targetAzureBlob},
	{Pattern: "BlobClient", Target: targetAzureBlob},
	{Pattern: "azurerm_storage_", Target: targetAzureBlob},
	{Pattern: "Microsoft.Storage/storageAccounts", Target: targetAzureBlob},

	// AWS S3
	{Pattern: "@aws-sdk/client-s3", Target: targetS3},
	{Pattern: "software.amazon.awssdk.services.s3", Target: targetS3},
	{Pattern: "S3Client", Target: targetS3},
	{Pattern: "AmazonS3Client", Target: targetS3},
	{Pattern: "aws-sdk-go-v2/service/s3", Target: targetS3},
	{Pattern: "aws_s3_", Target: targetS3},
	{Pattern: "AWS::S3::", Target: targetS3},

	// Secrets, Config & KMS
	{Pattern: "@aws-sdk/client-secrets-manager", Target: targetSecretsKMS},
	{Pattern: "@aws-sdk/client-ssm", Target: targetSecretsKMS},
	{Pattern: "@aws-sdk/client-kms", Target: targetSecretsKMS},
	{Pattern: "azure.keyvault", Target: targetSecretsKMS},
	{Pattern: "azure.appconfiguration", Target: targetSecretsKMS},
	{Pattern: "@azure/keyvault-secrets", Target: targetSecretsKMS},
	{Pattern: "@azure/keyvault-keys", Target: targetSecretsKMS},
	{Pattern: "@azure/app-configuration", Target: targetSecretsKMS},
	{Pattern: "Azure.Security.KeyVault", Target: targetSecretsKMS},
	{Pattern: "SecretClient", Target: targetSecretsKMS},
	{Pattern: "KeyClient", Target: targetSecretsKMS},
	{Pattern: "SecretsManagerClient", Target: targetSecretsKMS},
	{Pattern: "AmazonSecretsManagerClient", Target: targetSecretsKMS},
	{Pattern: "KmsClient", Target: targetSecretsKMS},
	{Pattern: "KMSClient", Target: targetSecretsKMS},
	{Pattern: "AmazonKeyManagementServiceClient", Target: targetSecretsKMS},
	{Pattern: "SSMClient", Target: targetSecretsKMS},
	{Pattern: "SsmClient", Target: targetSecretsKMS},
	{Pattern: "AmazonSimpleSystemsManagementClient", Target: targetSecretsKMS},
	{Pattern: "AppConfigurationClient", Target: targetSecretsKMS},
	{Pattern: "AzureAppConfigurationClient", Target: targetSecretsKMS},
	{Pattern: "aws_secretsmanager_", Target: targetSecretsKMS},
	{Pattern: "aws_ssm_parameter", Target: targetSecretsKMS},
	{Pattern: "aws_kms_", Target: targetSecretsKMS},
	{Pattern: "azurerm_key_vault", Target: targetSecretsKMS},
	{Pattern: "AWS::SecretsManager::", Target: targetSecretsKMS},
	{Pattern: "AWS::SSM::", Target: targetSecretsKMS},
	{Pattern: "AWS::KMS::", Target: targetSecretsKMS},

	// Serverless Runtime Shims
	{Pattern: "aws_lambda_powertools", Target: targetServerless},
	{Pattern: "awslambdaric", Target: targetServerless},
	{Pattern: "@azure/functions", Target: targetServerless},
	{Pattern: "Amazon.Lambda.Core", Target: targetServerless},
	{Pattern: "Microsoft.Azure.Functions.Worker", Target: targetServerless},
	{Pattern: "aws_lambda_function", Target: targetServerless},
	{Pattern: "azurerm_linux_function_app", Target: targetServerless},
	{Pattern: "azurerm_function_app", Target: targetServerless},
	{Pattern: "AWS::Lambda::", Target: targetServerless},
	{Pattern: "AWS::Serverless::", Target: targetServerless},

	// Tier-2 GenAI (AWS Bedrock Runtime & Azure OpenAI)
	{Pattern: "@aws-sdk/client-bedrock-runtime", Target: targetGenAI},
	{Pattern: "software.amazon.awssdk.services.bedrockruntime", Target: targetGenAI},
	{Pattern: "BedrockRuntimeClient", Target: targetGenAI},
	{Pattern: "BedrockRuntimeAsyncClient", Target: targetGenAI},
	{Pattern: "AmazonBedrockRuntimeClient", Target: targetGenAI},
	{Pattern: "Amazon.BedrockRuntime", Target: targetGenAI},
	{Pattern: "aws-sdk-go-v2/service/bedrockruntime", Target: targetGenAI},
	{Pattern: "aws_bedrock_", Target: targetGenAI},
	{Pattern: "AWS::Bedrock::", Target: targetGenAI},
	{Pattern: "AsyncAzureOpenAI", Target: targetGenAI},
	{Pattern: "AzureOpenAIClient", Target: targetGenAI},
	{Pattern: "AzureOpenAI", Target: targetGenAI},
	{Pattern: "@azure/openai", Target: targetGenAI},
	{Pattern: "com.azure.ai.openai", Target: targetGenAI},
	{Pattern: "Azure.AI.OpenAI", Target: targetGenAI},
	{Pattern: "OpenAIClientBuilder", Target: targetGenAI},
	{Pattern: "OpenAIClient", Target: targetGenAI},
	{Pattern: "azopenai", Target: targetGenAI},
	{Pattern: "azurerm_cognitive_deployment", Target: targetGenAI},
	{Pattern: "azurerm_ai_services", Target: targetGenAI},
	{Pattern: "Microsoft.CognitiveServices/accounts", Target: targetGenAI},

	// Tier-2 Workflows (AWS Step Functions & Azure Logic Apps / Durable Functions)
	{Pattern: "@aws-sdk/client-sfn", Target: targetWorkflows},
	{Pattern: "SFNClient", Target: targetWorkflows},
	{Pattern: "software.amazon.awssdk.services.sfn", Target: targetWorkflows},
	{Pattern: "SfnClient", Target: targetWorkflows},
	{Pattern: "SfnAsyncClient", Target: targetWorkflows},
	{Pattern: "Amazon.StepFunctions", Target: targetWorkflows},
	{Pattern: "AmazonStepFunctionsClient", Target: targetWorkflows},
	{Pattern: "Microsoft.DurableTask.Client", Target: targetWorkflows},
	{Pattern: "DurableTaskClient", Target: targetWorkflows},
	{Pattern: "aws-sdk-go-v2/service/sfn", Target: targetWorkflows},
	{Pattern: "aws_sfn_state_machine", Target: targetWorkflows},
	{Pattern: "aws_sfn_activity", Target: targetWorkflows},
	{Pattern: "AWS::StepFunctions::", Target: targetWorkflows},
	{Pattern: "azurerm_logic_app_", Target: targetWorkflows},
	{Pattern: "Microsoft.Logic/workflows", Target: targetWorkflows},

	// Tier-2 Identity (AWS Cognito User Pools & Microsoft Entra External ID / B2C)
	{Pattern: "@aws-sdk/client-cognito-identity-provider", Target: targetIdentity},
	{Pattern: "CognitoIdentityProviderClient", Target: targetIdentity},
	{Pattern: "CognitoIdentityProviderAsyncClient", Target: targetIdentity},
	{Pattern: "software.amazon.awssdk.services.cognitoidentityprovider", Target: targetIdentity},
	{Pattern: "Amazon.CognitoIdentityProvider", Target: targetIdentity},
	{Pattern: "AmazonCognitoIdentityProviderClient", Target: targetIdentity},
	{Pattern: "aws-sdk-go-v2/service/cognitoidentityprovider", Target: targetIdentity},
	{Pattern: "aws_cognito_user_pool", Target: targetIdentity},
	{Pattern: "AWS::Cognito::UserPool", Target: targetIdentity},
	{Pattern: "@azure/msal-node", Target: targetIdentity},
	{Pattern: "import msal", Target: targetIdentity},
	{Pattern: "from msal", Target: targetIdentity},
	{Pattern: "msal.ConfidentialClientApplication", Target: targetIdentity},
	{Pattern: "ConfidentialClientApplication", Target: targetIdentity},
	{Pattern: "PublicClientApplication", Target: targetIdentity},
	{Pattern: "com.microsoft.aad.msal4j", Target: targetIdentity},
	{Pattern: "Microsoft.Identity.Web", Target: targetIdentity},
	{Pattern: "AddMicrosoftIdentityWebApi", Target: targetIdentity},
	{Pattern: "microsoft-authentication-library-for-go", Target: targetIdentity},
	{Pattern: "azurerm_aadb2c_directory", Target: targetIdentity},
	{Pattern: "Microsoft.AzureActiveDirectory/b2cDirectories", Target: targetIdentity},
}

var (
	botoClientRe   = regexp.MustCompile(`(?:(\w+)\s*=\s*)?boto3\.(?:client|resource)\(\s*["']([a-z0-9-]+)["']`)
	newClientVarRe = regexp.MustCompile(`(?:^|[^.\w])(?:(?:const|let|var|final\s+\w+|\w+)\s+)?(\w+)\s*=\s*(?:new\s+)?([A-Z]\w*Client)\b`)
	methodCallRe   = regexp.MustCompile(`\b([A-Za-z_]\w*)\.([A-Za-z_]\w*)\s*\(`)
	commandNewRe   = regexp.MustCompile(`\bnew\s+([A-Z]\w*Command)\s*\(`)
	typedParamRe   = regexp.MustCompile(`\b([A-Z]\w*Client)\s+(\w+)\b`)
)

func botoServiceTarget(svc string) (serviceTarget, bool) {
	switch strings.ToLower(svc) {
	case "dynamodb", "dynamodbstreams":
		return targetDynamoDB, true
	case "sqs", "sns":
		return targetSQSSNS, true
	case "s3":
		return targetS3, true
	case "events":
		return targetEventBridge, true
	case "kinesis":
		return targetKinesis, true
	case "secretsmanager", "ssm", "kms":
		return targetSecretsKMS, true
	case "lambda":
		return targetServerless, true
	case "bedrock-runtime", "bedrock":
		return targetGenAI, true
	case "stepfunctions", "sfn":
		return targetWorkflows, true
	case "cognito-idp":
		return targetIdentity, true
	default:
		return serviceTarget{}, false
	}
}

func clientClassTarget(cls string) (serviceTarget, bool) {
	for _, r := range sdkAndIaCRules {
		if r.Pattern == cls {
			return r.Target, true
		}
	}
	return serviceTarget{}, false
}

func stripCommentsLine(line, lang string, inBlockComment *bool, tripleQuote *string) string {
	b := []byte(line)
	out := make([]byte, len(b))
	for i := range out {
		out[i] = ' '
	}

	allowHash := lang == "python" || lang == "terraform" || lang == "iac"
	allowSlashSlash := lang != "python"
	allowBlock := lang == "typescript" || lang == "java" || lang == "csharp" || lang == "terraform" || lang == "bicep"
	allowTriple := lang == "python"

	var quote byte
	escaped := false

	for i := 0; i < len(b); {
		if *inBlockComment {
			if i+1 < len(b) && b[i] == '*' && b[i+1] == '/' {
				*inBlockComment = false
				i += 2
				continue
			}
			i++
			continue
		}
		if *tripleQuote != "" {
			tq := *tripleQuote
			if i+3 <= len(b) && string(b[i:i+3]) == tq {
				*tripleQuote = ""
				i += 3
				continue
			}
			i++
			continue
		}

		c := b[i]
		if quote != 0 {
			out[i] = c
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == quote {
				quote = 0
			}
			i++
			continue
		}

		if allowTriple && i+3 <= len(b) {
			tri := string(b[i : i+3])
			if tri == `"""` || tri == `'''` {
				*tripleQuote = tri
				i += 3
				continue
			}
		}

		if c == '"' || c == '\'' || (c == '`' && lang == "typescript") {
			quote = c
			out[i] = c
			i++
			continue
		}

		if allowBlock && i+1 < len(b) && b[i] == '/' && b[i+1] == '*' {
			*inBlockComment = true
			i += 2
			continue
		}

		if allowSlashSlash && i+1 < len(b) && b[i] == '/' && b[i+1] == '/' {
			break
		}

		if allowHash && c == '#' {
			break
		}

		out[i] = c
		i++
	}

	return string(out)
}

func scanTextFile(sf SourceFile, engine *ruleEngine) []Finding {
	lines := strings.Split(string(sf.Content), "\n")
	var findings []Finding

	varBindings := make(map[string]serviceTarget)
	var fileTargets []serviceTarget
	addFileTarget := func(t serviceTarget) {
		for _, existing := range fileTargets {
			if existing.BridgeSlug == t.BridgeSlug {
				return
			}
		}
		fileTargets = append(fileTargets, t)
	}

	inBlockComment := false
	tripleQuote := ""

	for idx, rawLine := range lines {
		lineNum := idx + 1
		line := stripCommentsLine(rawLine, sf.Language, &inBlockComment, &tripleQuote)
		if strings.TrimSpace(line) == "" {
			continue
		}

		// 1. Track boto3.client("...") bindings & inline calls.
		for _, m := range botoClientRe.FindAllStringSubmatchIndex(line, -1) {
			varName := ""
			if m[2] >= 0 && m[3] >= 0 {
				varName = line[m[2]:m[3]]
			}
			svcName := line[m[4]:m[5]]
			if t, ok := botoServiceTarget(svcName); ok {
				if varName != "" {
					varBindings[varName] = t
				}
				addFileTarget(t)
				findings = append(findings, Finding{
					File:            sf.RelPath,
					Line:            lineNum,
					Column:          m[0] + 1,
					Language:        sf.Language,
					BridgeID:        t.BridgeID,
					BridgeSlug:      t.BridgeSlug,
					TerraformModule: t.TerraformModule,
					Symbol:          `boto3.client("` + svcName + `")`,
					Verdict:         VerdictPassStage1,
					Reason:          "Detected boto3 " + svcName + " client.",
					Recommendation:  "Deploy " + t.TerraformModule + " in sidecar_spec topology.",
				})
				// Handle chained inline call: boto3.client("dynamodb").put_item()
				rest := line[m[1]:]
				if dotIdx := strings.Index(rest, ")."); dotIdx >= 0 {
					after := rest[dotIdx+2:]
					if paren := strings.IndexByte(after, '('); paren > 0 {
						op := strings.TrimSpace(after[:paren])
						verdict, canonicalOp, reason, rec := engine.classifyOperation(t, op, line)
						findings = append(findings, Finding{
							File:            sf.RelPath,
							Line:            lineNum,
							Column:          m[1] + dotIdx + 3,
							Language:        sf.Language,
							BridgeID:        t.BridgeID,
							BridgeSlug:      t.BridgeSlug,
							TerraformModule: t.TerraformModule,
							Symbol:          svcName + "." + op,
							Operation:       canonicalOp,
							Verdict:         verdict,
							Reason:          reason,
							Recommendation:  rec,
						})
					}
				}
			}
		}

		// 2. Track typed parameters (e.g., BlobClient b) & client constructors (const c = new SQSClient({})).
		for _, m := range typedParamRe.FindAllStringSubmatch(line, -1) {
			if t, ok := clientClassTarget(m[1]); ok {
				varBindings[m[2]] = t
				addFileTarget(t)
			}
		}
		for _, m := range newClientVarRe.FindAllStringSubmatch(line, -1) {
			if t, ok := clientClassTarget(m[2]); ok {
				varBindings[m[1]] = t
				addFileTarget(t)
			}
		}

		// 3. SDK imports, constructors, and IaC resources.
		seenSlug := make(map[string]bool)
		for _, rule := range sdkAndIaCRules {
			if seenSlug[rule.Target.BridgeSlug] {
				continue
			}
			col := strings.Index(line, rule.Pattern)
			if col < 0 {
				continue
			}
			seenSlug[rule.Target.BridgeSlug] = true
			addFileTarget(rule.Target)
			verdict := VerdictPassStage1
			reason := "Detected Stage 1 compatible SDK/IaC reference: " + rule.Pattern
			rec := "Deploy " + rule.Target.TerraformModule + " in sidecar_spec topology."
			if rule.Native {
				verdict = VerdictPassNativeGCP
				reason = "Detected MongoDB/DocumentDB workload compatible with GCP native Firestore."
				rec = "Firestore with MongoDB compatibility (Category 0 — no wire bridge needed)."
			} else if rule.Pattern == "AppendBlobClient" || rule.Pattern == "PageBlobClient" {
				verdict = VerdictWarnConfigOrScale
				reason = "Azure AppendBlob/PageBlob client requires ZONAL_APPENDABLE or COALESCED_COMPOSE/SPARSE_EXTENTS configuration (STOR-LIM-03)."
				rec = "Enable ZONAL_APPENDABLE or verify 1 Hz coalescing profile in azure-blob-storage module."
			}
			findings = append(findings, Finding{
				File:            sf.RelPath,
				Line:            lineNum,
				Column:          col + 1,
				Language:        sf.Language,
				BridgeID:        rule.Target.BridgeID,
				BridgeSlug:      rule.Target.BridgeSlug,
				TerraformModule: rule.Target.TerraformModule,
				Symbol:          rule.Pattern,
				Verdict:         verdict,
				Reason:          reason,
				Recommendation:  rec,
			})
		}

		// 4. AWS SDK v3 / JS Command constructors (e.g., SendMessageCommand, SelectObjectContentCommand).
		for _, m := range commandNewRe.FindAllStringSubmatchIndex(line, -1) {
			cmdName := line[m[2]:m[3]]
			var chosen serviceTarget
			var matched bool
			if len(fileTargets) == 1 {
				chosen = fileTargets[0]
				matched = true
			} else {
				norm := normalizeOpName(cmdName)
				if ops, ok := engine.opsByNorm[norm]; ok && len(ops) > 0 {
					chosen = ops[0].Target
					matched = true
				}
			}
			if matched && chosen.BridgeID != "native-gcp" {
				verdict, canonicalOp, reason, rec := engine.classifyOperation(chosen, cmdName, line)
				findings = append(findings, Finding{
					File:            sf.RelPath,
					Line:            lineNum,
					Column:          m[0] + 1,
					Language:        sf.Language,
					BridgeID:        chosen.BridgeID,
					BridgeSlug:      chosen.BridgeSlug,
					TerraformModule: chosen.TerraformModule,
					Symbol:          cmdName,
					Operation:       canonicalOp,
					Verdict:         verdict,
					Reason:          reason,
					Recommendation:  rec,
				})
			}
		}

		// 5. Receiver method calls (e.g., ddb.put_item, sqs.change_message_visibility, s3.select_object_content, b.UploadAsync).
		for _, m := range methodCallRe.FindAllStringSubmatchIndex(line, -1) {
			recv := line[m[2]:m[3]]
			op := line[m[4]:m[5]]
			if recv == "boto3" || op == "client" || op == "resource" {
				continue
			}
			t, ok := varBindings[recv]
			if !ok {
				continue
			}
			if t.BridgeID == "native-gcp" {
				continue
			}
			verdict, canonicalOp, reason, rec := engine.classifyOperation(t, op, line)
			findings = append(findings, Finding{
				File:            sf.RelPath,
				Line:            lineNum,
				Column:          m[0] + 1,
				Language:        sf.Language,
				BridgeID:        t.BridgeID,
				BridgeSlug:      t.BridgeSlug,
				TerraformModule: t.TerraformModule,
				Symbol:          recv + "." + op,
				Operation:       canonicalOp,
				Verdict:         verdict,
				Reason:          reason,
				Recommendation:  rec,
			})
		}
	}

	return findings
}
