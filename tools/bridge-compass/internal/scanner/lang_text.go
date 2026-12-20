package scanner

import (
	"regexp"
	"sort"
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
	botoClientRe       = regexp.MustCompile(`(?:([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*)\s*=\s*)?boto3\.(?:client|resource)\s*\(\s*["']([a-z0-9-]+)["']`)
	newClientVarRe     = regexp.MustCompile(`(?:^|[^\w.])(?:(?:(?:const|let|var|using\s+var|final\s+\w+|(?:private|public|protected|readonly)\s+(?:(?:final|readonly)\s+)?\w*|[A-Z]\w*Client)\s+)?([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*)\s*=\s*(?:new\s+)?([A-Z]\w*)\s*(?:\(|\.(?:from|create|builder)\s*\())`)
	methodCallRe       = regexp.MustCompile(`\b([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*)\.([A-Za-z_]\w*)\s*\(`)
	commandNewRe       = regexp.MustCompile(`\bnew\s+([A-Z]\w*Command)\s*\(`)
	cmdVarAssignRe     = regexp.MustCompile(`\b(?:const|let|var)\s+([A-Za-z_]\w*)\s*=\s*new\s+([A-Z]\w*Command)\s*\(`)
	typedParamRe       = regexp.MustCompile(`\b([A-Z]\w*Client)\s+([A-Za-z_]\w*)\b`)
	tsTypedDeclRe      = regexp.MustCompile(`\b(?:(?:private|public|protected|readonly)\s+)*([A-Za-z_]\w*)\s*\??\s*:\s*([A-Z]\w*Client)\b`)
	jsImportRe         = regexp.MustCompile(`(?s)\bimport\s*\{([^}]+)\}\s*from\s*["']([^"']+)["']`)
	jsRequireRe        = regexp.MustCompile(`(?s)\b(?:const|let|var)\s*\{([^}]+)\}\s*=\s*require\s*\(\s*["']([^"']+)["']\s*\)`)
	jsArrayDestructRe  = regexp.MustCompile(`(?s)\b(?:const|let|var)\s*\[([^\]]+)\]\s*=\s*\[([^\]]+)\]`)
	jsVarDeclRe        = regexp.MustCompile(`\b(?:const|let|var)\s+([A-Za-z_]\w*)\s*=\s*([^\n;]+)`)
	jsBareReassignRe   = regexp.MustCompile(`(?m)^[ \t]*([A-Za-z_]\w*)\s*=\s*([^=\n;]+)`)
	identOrSelectorRe  = regexp.MustCompile(`^[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*$`)
	jsSendPrefixRe     = regexp.MustCompile(`([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*)\.send\s*\(\s*$`)
	pyDefRe            = regexp.MustCompile(`^([ \t]*)(?:async\s+)?def\s+[A-Za-z_]\w*\s*\(([^)]*)\)`)
	pyClassRe          = regexp.MustCompile(`^([ \t]*)class\s+[A-Za-z_]\w*`)
	pyTupleAssignRe    = regexp.MustCompile(`(?m)^[ \t]*([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*(?:\s*,\s*[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*)+)\s*=\s*(.+)$`)
	pySimpleAssignRe   = regexp.MustCompile(`(?m)^[ \t]*([A-Za-z_]\w*)\s*=\s*(.+)$`)
	classHeaderRe      = regexp.MustCompile(`\bclass\s+[A-Za-z_]\w*[^{;]*$`)
	singleIdentRe      = regexp.MustCompile(`^[A-Za-z_]\w*$`)
	jsObjectLitDeclRe  = regexp.MustCompile(`\b(?:const|let|var)\s+([A-Za-z_]\w*)\s*=\s*\{`)
	jsObjectPropNewRe  = regexp.MustCompile(`\b([A-Za-z_]\w*)\s*:\s*(?:new\s+)?([A-Z]\w*)\s*(?:\(|\.(?:from|create|builder)\s*\()`)
	chainedDotMethodRe = regexp.MustCompile(`^\s*\.\s*([A-Za-z_]\w*)\s*\(`)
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

func jsModuleTarget(mod string) (serviceTarget, bool) {
	for _, r := range sdkAndIaCRules {
		if r.Pattern == mod {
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

type textBinding struct {
	known    bool
	target   serviceTarget
	isCmdVar bool
}

type textScope struct {
	parent   *textScope
	start    int
	end      int
	isClass  bool
	bindings map[string]textBinding
	children []*textScope
}

func newTextScope(parent *textScope, start, end int, isClass bool) *textScope {
	s := &textScope{
		parent:   parent,
		start:    start,
		end:      end,
		isClass:  isClass,
		bindings: make(map[string]textBinding),
	}
	if parent != nil {
		parent.children = append(parent.children, s)
	}
	return s
}

func (s *textScope) lookup(name string) (textBinding, bool) {
	for cur := s; cur != nil; cur = cur.parent {
		if b, exists := cur.bindings[name]; exists {
			return b, true
		}
	}
	return textBinding{}, false
}

func (s *textScope) enclosingClass() *textScope {
	for cur := s; cur != nil; cur = cur.parent {
		if cur.isClass {
			return cur
		}
	}
	return s
}

func (s *textScope) scopeAt(offset int) *textScope {
	cur := s
	for {
		var next *textScope
		for _, ch := range cur.children {
			if offset >= ch.start && offset < ch.end {
				next = ch
				break
			}
		}
		if next == nil {
			return cur
		}
		cur = next
	}
}

type importedCmd struct {
	Target       serviceTarget
	OriginalName string
}

type textEventKind int

const (
	eventBind textEventKind = iota
	eventBoto
	eventCommand
	eventMethodCall
)

type textEvent struct {
	offset       int
	kind         textEventKind
	scope        *textScope
	bindName     string
	bindVal      textBinding
	bindCopyFrom string
	bindClass    bool
	botoVar      string
	botoSvc      string
	botoEnd      int
	cmdName      string
	cmdEnd       int
	recvChain    string
	methodName   string
	dotOffset    int
	openParen    int
}

func computeParenDepths(cleanText, lang string) []int {
	depths := make([]int, len(cleanText)+1)
	depth := 0
	var quote byte
	escaped := false
	for i := 0; i < len(cleanText); i++ {
		depths[i] = depth
		c := cleanText[i]
		if quote != 0 {
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == quote {
				quote = 0
			}
			continue
		}
		if c == '"' || c == '\'' || (c == '`' && lang == "typescript") {
			quote = c
			continue
		}
		if c == '(' || c == '[' {
			depth++
		} else if (c == ')' || c == ']') && depth > 0 {
			depth--
		}
	}
	depths[len(cleanText)] = depth
	return depths
}

func findMatchingDelim(text string, openIdx int, openCh, closeCh byte, lang string) int {
	if openIdx < 0 || openIdx >= len(text) || text[openIdx] != openCh {
		return -1
	}
	depth := 0
	var quote byte
	escaped := false
	for i := openIdx; i < len(text); i++ {
		c := text[i]
		if quote != 0 {
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == quote {
				quote = 0
			}
			continue
		}
		if c == '"' || c == '\'' || (c == '`' && lang == "typescript") {
			quote = c
			continue
		}
		if c == openCh {
			depth++
		} else if c == closeCh {
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func extractCallText(cleanText string, startIdx, openParenIdx int, lang string) string {
	if openParenIdx >= 0 {
		if closeIdx := findMatchingDelim(cleanText, openParenIdx, '(', ')', lang); closeIdx >= startIdx {
			return cleanText[startIdx : closeIdx+1]
		}
	}
	end := strings.IndexByte(cleanText[startIdx:], '\n')
	if end < 0 {
		return cleanText[startIdx:]
	}
	return cleanText[startIdx : startIdx+end]
}

func buildBraceScopes(cleanText, lang string, importedClients map[string]serviceTarget) *textScope {
	root := newTextScope(nil, 0, len(cleanText)+1, false)
	if lang != "typescript" && lang != "java" && lang != "csharp" {
		return root
	}

	stack := []*textScope{root}
	var quote byte
	escaped := false
	for i := 0; i < len(cleanText); i++ {
		c := cleanText[i]
		if quote != 0 {
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == quote {
				quote = 0
			}
			continue
		}
		if c == '"' || c == '\'' || (c == '`' && lang == "typescript") {
			quote = c
			continue
		}
		if c == '{' {
			parent := stack[len(stack)-1]
			headerStart := i - 160
			if headerStart < 0 {
				headerStart = 0
			}
			header := cleanText[headerStart:i]
			isClass := classHeaderRe.MatchString(header)
			child := newTextScope(parent, i, len(cleanText)+1, isClass)
			bindPrecedingHeaderParams(cleanText, i, lang, child, importedClients)
			stack = append(stack, child)
		} else if c == '}' && len(stack) > 1 {
			top := stack[len(stack)-1]
			top.end = i + 1
			stack = stack[:len(stack)-1]
		} else if lang == "typescript" && c == '=' && i+1 < len(cleanText) && cleanText[i+1] == '>' {
			// Handle braceless arrow functions: `(c: S3Client) => c.send(...)`
			k := i + 2
			for k < len(cleanText) && isSpaceByte(cleanText[k]) {
				k++
			}
			if k < len(cleanText) && cleanText[k] != '{' {
				endIdx := findArrowExprEnd(cleanText, k)
				parent := stack[len(stack)-1]
				child := newTextScope(parent, k, endIdx, false)
				bindPrecedingHeaderParams(cleanText, i+2, lang, child, importedClients)
			}
		}
	}
	return root
}

func findArrowExprEnd(cleanText string, start int) int {
	pDepth, bDepth, cDepth := 0, 0, 0
	var quote byte
	escaped := false
	for i := start; i < len(cleanText); i++ {
		c := cleanText[i]
		if quote != 0 {
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == quote {
				quote = 0
			}
			continue
		}
		if c == '"' || c == '\'' || c == '`' {
			quote = c
			continue
		}
		switch c {
		case '(':
			pDepth++
		case ')':
			if pDepth > 0 {
				pDepth--
			} else {
				return i
			}
		case '[':
			bDepth++
		case ']':
			if bDepth > 0 {
				bDepth--
			}
		case '{':
			cDepth++
		case '}':
			if cDepth > 0 {
				cDepth--
			} else {
				return i
			}
		case ';', '\n':
			if pDepth == 0 && bDepth == 0 && cDepth == 0 {
				return i
			}
		}
	}
	return len(cleanText)
}

func bindPrecedingHeaderParams(cleanText string, braceIdx int, lang string, scope *textScope, importedClients map[string]serviceTarget) {
	// Walk backward from '{' skipping whitespace, return-type annotations, arrow '=>', throws clauses, etc.
	j := braceIdx - 1
	for j >= 0 && isSpaceByte(cleanText[j]) {
		j--
	}
	if j < 0 {
		return
	}
	// Skip TS arrow '=>'
	if j >= 1 && cleanText[j-1] == '=' && cleanText[j] == '>' {
		j -= 2
		for j >= 0 && isSpaceByte(cleanText[j]) {
			j--
		}
	}
	// If we encounter a return type like `): Promise<void>` or `) throws IOException`, scan back to `)`
	// within a bounded window without crossing statement separators `;`, `{`, `}`.
	if j >= 0 && cleanText[j] != ')' {
		limit := j - 120
		if limit < 0 {
			limit = 0
		}
		found := -1
		for k := j; k >= limit; k-- {
			ch := cleanText[k]
			if ch == ';' || ch == '{' || ch == '}' {
				break
			}
			if ch == ')' {
				found = k
				break
			}
		}
		if found < 0 {
			return
		}
		j = found
	}
	if j < 0 || cleanText[j] != ')' {
		return
	}
	// Find matching '(' walking backward.
	depth := 0
	openIdx := -1
	for k := j; k >= 0; k-- {
		ch := cleanText[k]
		if ch == ')' {
			depth++
		} else if ch == '(' {
			depth--
			if depth == 0 {
				openIdx = k
				break
			}
		}
	}
	if openIdx < 0 {
		return
	}
	// Ignore control-flow conditions like `if (...)` / `while (...)` / `switch (...)` (except `try (...)`).
	before := strings.TrimSpace(cleanText[maxInt(0, openIdx-32):openIdx])
	if strings.HasSuffix(before, "if") || strings.HasSuffix(before, "while") || strings.HasSuffix(before, "switch") || strings.HasSuffix(before, "for") {
		return
	}

	paramList := cleanText[openIdx+1 : j]
	for _, rawParam := range splitTopLevelCommas(paramList) {
		p := strings.TrimSpace(rawParam)
		if p == "" {
			continue
		}
		// Handle try-with-resources: `DynamoDbClient ddb = DynamoDbClient.builder()...`
		if eqIdx := strings.IndexByte(p, '='); eqIdx >= 0 {
			lhs := strings.TrimSpace(p[:eqIdx])
			rhs := strings.TrimSpace(p[eqIdx+1:])
			if t, ok := resolveClientExpr(rhs, importedClients); ok {
				name := lastIdent(lhs)
				if name != "" {
					scope.bindings[name] = textBinding{known: true, target: t}
					continue
				}
			}
			p = lhs
		}
		if lang == "typescript" {
			// TS param: `[private|readonly] name[?]: Type` or untyped `name`
			if colonIdx := strings.IndexByte(p, ':'); colonIdx >= 0 {
				namePart := strings.TrimSpace(p[:colonIdx])
				namePart = strings.TrimSuffix(namePart, "?")
				name := lastIdent(namePart)
				typePart := strings.TrimSpace(p[colonIdx+1:])
				typeIdent := firstIdent(typePart)
				if name != "" {
					if t, ok := lookupClientClass(typeIdent, importedClients); ok {
						scope.bindings[name] = textBinding{known: true, target: t}
						if strings.Contains(namePart, "private") || strings.Contains(namePart, "public") || strings.Contains(namePart, "protected") || strings.Contains(namePart, "readonly") {
							scope.enclosingClass().bindings["this."+name] = textBinding{known: true, target: t}
						}
					} else {
						scope.bindings[name] = textBinding{known: false}
					}
				}
			} else if name := lastIdent(p); name != "" {
				scope.bindings[name] = textBinding{known: false}
			}
		} else {
			// Java / C# param: `[final] Type name`
			parts := strings.Fields(p)
			if len(parts) >= 2 {
				name := parts[len(parts)-1]
				typeName := strings.TrimSuffix(parts[len(parts)-2], "?")
				if t, ok := lookupClientClass(typeName, importedClients); ok {
					scope.bindings[name] = textBinding{known: true, target: t}
				} else if singleIdentRe.MatchString(name) {
					scope.bindings[name] = textBinding{known: false}
				}
			}
		}
	}
}

func buildPythonScopes(cleanLines []string, lineStarts []int, totalLen int) *textScope {
	root := newTextScope(nil, 0, totalLen+1, false)
	type pyFrame struct {
		indent int
		scope  *textScope
	}
	stack := []pyFrame{{indent: -1, scope: root}}

	for idx, line := range cleanLines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		indent := leadingIndent(line)
		for len(stack) > 1 && indent <= stack[len(stack)-1].indent {
			stack[len(stack)-1].scope.end = lineStarts[idx]
			stack = stack[:len(stack)-1]
		}
		if m := pyClassRe.FindStringSubmatch(line); len(m) > 0 {
			sc := newTextScope(stack[len(stack)-1].scope, lineStarts[idx], totalLen+1, true)
			stack = append(stack, pyFrame{indent: indent, scope: sc})
			continue
		}
		if m := pyDefRe.FindStringSubmatch(line); len(m) == 3 {
			sc := newTextScope(stack[len(stack)-1].scope, lineStarts[idx], totalLen+1, false)
			for _, rawParam := range splitTopLevelCommas(m[2]) {
				p := strings.TrimSpace(rawParam)
				if p == "" || p == "*" || p == "/" {
					continue
				}
				p = strings.TrimLeft(p, "*")
				if eqIdx := strings.IndexByte(p, '='); eqIdx >= 0 {
					p = strings.TrimSpace(p[:eqIdx])
				}
				if colonIdx := strings.IndexByte(p, ':'); colonIdx >= 0 {
					name := strings.TrimSpace(p[:colonIdx])
					typeName := firstIdent(strings.TrimSpace(p[colonIdx+1:]))
					if name != "" && name != "self" && name != "cls" {
						if t, ok := clientClassTarget(typeName); ok {
							sc.bindings[name] = textBinding{known: true, target: t}
						} else {
							sc.bindings[name] = textBinding{known: false}
						}
					}
				} else if singleIdentRe.MatchString(p) && p != "self" && p != "cls" {
					sc.bindings[p] = textBinding{known: false}
				}
			}
			stack = append(stack, pyFrame{indent: indent, scope: sc})
		}
	}
	return root
}

func leadingIndent(line string) int {
	n := 0
	for i := 0; i < len(line); i++ {
		if line[i] == ' ' {
			n++
		} else if line[i] == '\t' {
			n += 4
		} else {
			break
		}
	}
	return n
}

func isSpaceByte(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func firstIdent(s string) string {
	s = strings.TrimSpace(s)
	i := 0
	for i < len(s) && (s[i] == '_' || (s[i] >= 'a' && s[i] <= 'z') || (s[i] >= 'A' && s[i] <= 'Z') || (i > 0 && s[i] >= '0' && s[i] <= '9')) {
		i++
	}
	return s[:i]
}

func lastIdent(s string) string {
	parts := strings.Fields(s)
	if len(parts) == 0 {
		return ""
	}
	cand := parts[len(parts)-1]
	cand = strings.TrimPrefix(cand, "...")
	if singleIdentRe.MatchString(cand) {
		return cand
	}
	return ""
}

func splitTopLevelCommas(s string) []string {
	var out []string
	depthParen, depthBrack, depthBrace, depthAngle := 0, 0, 0, 0
	var quote byte
	escaped := false
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == quote {
				quote = 0
			}
			continue
		}
		switch c {
		case '"', '\'', '`':
			quote = c
		case '(':
			depthParen++
		case ')':
			if depthParen > 0 {
				depthParen--
			}
		case '[':
			depthBrack++
		case ']':
			if depthBrack > 0 {
				depthBrack--
			}
		case '{':
			depthBrace++
		case '}':
			if depthBrace > 0 {
				depthBrace--
			}
		case '<':
			depthAngle++
		case '>':
			if depthAngle > 0 {
				depthAngle--
			}
		case ',':
			if depthParen == 0 && depthBrack == 0 && depthBrace == 0 && depthAngle == 0 {
				out = append(out, s[start:i])
				start = i + 1
			}
		}
	}
	out = append(out, s[start:])
	return out
}

func lookupClientClass(cls string, importedClients map[string]serviceTarget) (serviceTarget, bool) {
	if t, ok := clientClassTarget(cls); ok {
		return t, true
	}
	if importedClients != nil {
		if t, ok := importedClients[cls]; ok {
			return t, true
		}
	}
	return serviceTarget{}, false
}

func resolveClientExpr(expr string, importedClients map[string]serviceTarget) (serviceTarget, bool) {
	trimmed := strings.TrimSpace(expr)
	if m := botoClientRe.FindStringSubmatch(trimmed); len(m) == 3 {
		if t, ok := botoServiceTarget(m[2]); ok {
			return t, true
		}
	}
	if strings.HasPrefix(trimmed, "new ") {
		cls := firstIdent(strings.TrimSpace(trimmed[4:]))
		if t, ok := lookupClientClass(cls, importedClients); ok {
			return t, true
		}
	}
	cls := firstIdent(trimmed)
	if cls != "" {
		if t, ok := lookupClientClass(cls, importedClients); ok {
			return t, true
		}
	}
	return serviceTarget{}, false
}

func parseJSImports(cleanText string) (map[string]importedCmd, map[string]serviceTarget) {
	cmds := make(map[string]importedCmd)
	clients := make(map[string]serviceTarget)

	handleSpec := func(specList, modPath string) {
		t, ok := jsModuleTarget(modPath)
		if !ok {
			return
		}
		for _, item := range strings.Split(specList, ",") {
			item = strings.TrimSpace(item)
			if item == "" {
				continue
			}
			item = strings.TrimPrefix(item, "type ")
			orig := item
			local := item
			if parts := strings.Split(item, " as "); len(parts) == 2 {
				orig = strings.TrimSpace(parts[0])
				local = strings.TrimSpace(parts[1])
			} else if parts := strings.Split(item, ":"); len(parts) == 2 {
				orig = strings.TrimSpace(parts[0])
				local = strings.TrimSpace(parts[1])
			}
			if orig == "" || local == "" {
				continue
			}
			if strings.HasSuffix(orig, "Command") {
				cmds[local] = importedCmd{Target: t, OriginalName: orig}
			} else if strings.HasSuffix(orig, "Client") {
				clients[local] = t
			}
		}
	}

	for _, m := range jsImportRe.FindAllStringSubmatch(cleanText, -1) {
		handleSpec(m[1], m[2])
	}
	for _, m := range jsRequireRe.FindAllStringSubmatch(cleanText, -1) {
		handleSpec(m[1], m[2])
	}
	return cmds, clients
}

func scanTextFile(sf SourceFile, engine *ruleEngine) []Finding {
	rawLines := strings.Split(string(sf.Content), "\n")
	cleanLines := make([]string, len(rawLines))
	lineStarts := make([]int, len(rawLines))
	inBlockComment := false
	tripleQuote := ""
	offset := 0
	for idx, rawLine := range rawLines {
		lineStarts[idx] = offset
		cleanLines[idx] = stripCommentsLine(rawLine, sf.Language, &inBlockComment, &tripleQuote)
		offset += len(cleanLines[idx]) + 1
	}
	cleanText := strings.Join(cleanLines, "\n")

	posAt := func(off int) (int, int) {
		if off < 0 {
			return 1, 1
		}
		idx := sort.Search(len(lineStarts), func(i int) bool {
			return lineStarts[i] > off
		}) - 1
		if idx < 0 {
			idx = 0
		}
		return idx + 1, off - lineStarts[idx] + 1
	}

	var findings []Finding
	var fileTargets []serviceTarget
	fileTargetSet := make(map[string]bool)
	addFileTarget := func(t serviceTarget) {
		if fileTargetSet[t.BridgeSlug] {
			return
		}
		fileTargetSet[t.BridgeSlug] = true
		fileTargets = append(fileTargets, t)
	}

	// Pass 1: SDK imports, constructors, and IaC resources (highest-severity match per BridgeSlug per line).
	for idx, line := range cleanLines {
		if strings.TrimSpace(line) == "" {
			continue
		}
		lineNum := idx + 1
		bestBySlug := make(map[string]Finding)
		bestTarget := make(map[string]serviceTarget)
		var slugOrder []string

		for _, rule := range sdkAndIaCRules {
			col := strings.Index(line, rule.Pattern)
			if col < 0 {
				continue
			}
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
			} else if rule.Pattern == "CosmosClient" {
				absOff := lineStarts[idx] + col
				openParen := strings.IndexByte(cleanText[absOff:], '(')
				callSnippet := line
				if openParen >= 0 && openParen < 40 {
					callSnippet = extractCallText(cleanText, absOff, absOff+openParen, sf.Language)
				}
				if strings.Contains(strings.ToLower(callSnippet), "connectionmode.direct") {
					verdict = VerdictWarnConfigOrScale
					reason = "Cosmos Direct TCP mode is incompatible with HTTP wire bridge (COSMOS-LIM-01)."
					rec = "Switch CosmosClientOptions to ConnectionMode.Gateway."
				}
			}

			cand := Finding{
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
			}

			slug := rule.Target.BridgeSlug
			if prev, exists := bestBySlug[slug]; !exists {
				bestBySlug[slug] = cand
				bestTarget[slug] = rule.Target
				slugOrder = append(slugOrder, slug)
			} else if verdictSeverity(cand.Verdict) > verdictSeverity(prev.Verdict) {
				bestBySlug[slug] = cand
				bestTarget[slug] = rule.Target
			}
		}

		for _, slug := range slugOrder {
			addFileTarget(bestTarget[slug])
			findings = append(findings, bestBySlug[slug])
		}
	}

	// Pass 2: Parse JS/TS named imports/requires and build lexical scopes.
	var importedCmds map[string]importedCmd
	var importedClients map[string]serviceTarget
	if sf.Language == "typescript" {
		importedCmds, importedClients = parseJSImports(cleanText)
	}

	var rootScope *textScope
	if sf.Language == "python" {
		rootScope = buildPythonScopes(cleanLines, lineStarts, len(cleanText))
	} else {
		rootScope = buildBraceScopes(cleanText, sf.Language, importedClients)
	}

	// Pass 3: Collect bindings and call events across cleanText (multi-line aware) and replay in lexical offset order.
	parenDepths := computeParenDepths(cleanText, sf.Language)
	var events []textEvent
	sdkBoundOffsets := make(map[int]bool)

	// 3a. boto3.client / boto3.resource (single-line and multi-line).
	for _, m := range botoClientRe.FindAllStringSubmatchIndex(cleanText, -1) {
		varName := ""
		if m[2] >= 0 && m[3] >= 0 {
			varName = cleanText[m[2]:m[3]]
			sdkBoundOffsets[m[2]] = true
		}
		svcName := cleanText[m[4]:m[5]]
		if t, ok := botoServiceTarget(svcName); ok {
			addFileTarget(t)
			events = append(events, textEvent{
				offset:  m[0],
				kind:    eventBoto,
				scope:   rootScope.scopeAt(m[0]),
				botoVar: varName,
				botoSvc: svcName,
				botoEnd: m[1],
				bindVal: textBinding{known: true, target: t},
			})
		}
	}

	// 3b. Client constructor assignments (supports multi-line, selector chains like this.ddb / self.s3, .from/.create/.builder).
	for _, m := range newClientVarRe.FindAllStringSubmatchIndex(cleanText, -1) {
		if parenDepths[m[2]] > 0 {
			// Header bindings like `try (DynamoDbClient ddb = ...)` are scoped by bindPrecedingHeaderParams.
			continue
		}
		lhs := cleanText[m[2]:m[3]]
		cls := cleanText[m[4]:m[5]]
		if t, ok := lookupClientClass(cls, importedClients); ok {
			addFileTarget(t)
			sdkBoundOffsets[m[2]] = true
			bindClass := strings.HasPrefix(lhs, "this.") || strings.HasPrefix(lhs, "self.")
			events = append(events, textEvent{
				offset:    m[2],
				kind:      eventBind,
				scope:     rootScope.scopeAt(m[2]),
				bindName:  lhs,
				bindVal:   textBinding{known: true, target: t},
				bindClass: bindClass,
			})
		}
	}

	// 3c. Typed variable/field declarations (Java/C# `Type name`, TS/Python `name: Type`) outside parameter lists.
	for _, m := range typedParamRe.FindAllStringSubmatchIndex(cleanText, -1) {
		if parenDepths[m[4]] > 0 {
			continue
		}
		cls := cleanText[m[2]:m[3]]
		name := cleanText[m[4]:m[5]]
		if t, ok := lookupClientClass(cls, importedClients); ok {
			addFileTarget(t)
			sc := rootScope.scopeAt(m[4])
			events = append(events, textEvent{
				offset:   m[4],
				kind:     eventBind,
				scope:    sc,
				bindName: name,
				bindVal:  textBinding{known: true, target: t},
			})
			if sc.isClass {
				events = append(events, textEvent{
					offset:    m[4],
					kind:      eventBind,
					scope:     sc,
					bindName:  "this." + name,
					bindVal:   textBinding{known: true, target: t},
					bindClass: true,
				})
			}
		}
	}
	if sf.Language == "typescript" || sf.Language == "python" {
		for _, m := range tsTypedDeclRe.FindAllStringSubmatchIndex(cleanText, -1) {
			if parenDepths[m[2]] > 0 {
				continue
			}
			name := cleanText[m[2]:m[3]]
			cls := cleanText[m[4]:m[5]]
			if t, ok := lookupClientClass(cls, importedClients); ok {
				addFileTarget(t)
				sc := rootScope.scopeAt(m[2])
				if sc.isClass && sf.Language == "typescript" {
					events = append(events, textEvent{
						offset:    m[2],
						kind:      eventBind,
						scope:     sc,
						bindName:  "this." + name,
						bindVal:   textBinding{known: true, target: t},
						bindClass: true,
					})
				} else {
					events = append(events, textEvent{
						offset:   m[2],
						kind:     eventBind,
						scope:    sc,
						bindName: name,
						bindVal:  textBinding{known: true, target: t},
					})
				}
			}
		}
	}

	// 3d. Multi-value / destructuring / object-literal client bindings.
	if sf.Language == "typescript" {
		for _, m := range jsArrayDestructRe.FindAllStringSubmatchIndex(cleanText, -1) {
			lhsParts := splitTopLevelCommas(cleanText[m[2]:m[3]])
			rhsParts := splitTopLevelCommas(cleanText[m[4]:m[5]])
			sc := rootScope.scopeAt(m[0])
			for i := 0; i < len(lhsParts) && i < len(rhsParts); i++ {
				name := strings.TrimSpace(lhsParts[i])
				if !singleIdentRe.MatchString(name) {
					continue
				}
				if t, ok := resolveClientExpr(rhsParts[i], importedClients); ok {
					addFileTarget(t)
					events = append(events, textEvent{
						offset:   m[0],
						kind:     eventBind,
						scope:    sc,
						bindName: name,
						bindVal:  textBinding{known: true, target: t},
					})
				} else {
					events = append(events, textEvent{
						offset:   m[0],
						kind:     eventBind,
						scope:    sc,
						bindName: name,
						bindVal:  textBinding{known: false},
					})
				}
			}
		}

		// Object literal client containers: `const clients = { ddb: new DynamoDBClient({}), s3: new S3Client({}) }`
		for _, m := range jsObjectLitDeclRe.FindAllStringSubmatchIndex(cleanText, -1) {
			objName := cleanText[m[2]:m[3]]
			braceIdx := m[1] - 1
			closeIdx := findMatchingDelim(cleanText, braceIdx, '{', '}', sf.Language)
			if closeIdx <= braceIdx {
				continue
			}
			body := cleanText[braceIdx+1 : closeIdx]
			sc := rootScope.scopeAt(m[0])
			for _, pm := range jsObjectPropNewRe.FindAllStringSubmatch(body, -1) {
				if t, ok := lookupClientClass(pm[2], importedClients); ok {
					addFileTarget(t)
					events = append(events, textEvent{
						offset:   m[0],
						kind:     eventBind,
						scope:    sc,
						bindName: objName + "." + pm[1],
						bindVal:  textBinding{known: true, target: t},
					})
				}
			}
		}

		// Command variable bindings: `const cmd = new PutItemCommand(...)`
		for _, m := range cmdVarAssignRe.FindAllStringSubmatchIndex(cleanText, -1) {
			varName := cleanText[m[2]:m[3]]
			sdkBoundOffsets[m[2]] = true
			events = append(events, textEvent{
				offset:   m[2],
				kind:     eventBind,
				scope:    rootScope.scopeAt(m[2]),
				bindName: varName,
				bindVal:  textBinding{known: false, isCmdVar: true},
			})
		}

		// Shadowing non-SDK local variable declarations (`const x = otherClient()`) and variable copies (`const alias = ddb`).
		for _, m := range jsVarDeclRe.FindAllStringSubmatchIndex(cleanText, -1) {
			if sdkBoundOffsets[m[2]] || parenDepths[m[2]] > 0 {
				continue
			}
			name := cleanText[m[2]:m[3]]
			rhs := strings.TrimSpace(cleanText[m[4]:m[5]])
			if _, ok := resolveClientExpr(rhs, importedClients); ok {
				continue
			}
			if strings.HasPrefix(rhs, "new ") && strings.Contains(rhs, "Command") {
				continue
			}
			copyFrom := ""
			if identOrSelectorRe.MatchString(rhs) {
				copyFrom = rhs
			}
			events = append(events, textEvent{
				offset:       m[2],
				kind:         eventBind,
				scope:        rootScope.scopeAt(m[2]),
				bindName:     name,
				bindCopyFrom: copyFrom,
				bindVal:      textBinding{known: false},
			})
		}

		// Bare reassignments (`c = otherClient()` or `c = ddb`) at statement level.
		for _, m := range jsBareReassignRe.FindAllStringSubmatchIndex(cleanText, -1) {
			if sdkBoundOffsets[m[2]] || parenDepths[m[2]] > 0 {
				continue
			}
			name := cleanText[m[2]:m[3]]
			rhs := strings.TrimSpace(cleanText[m[4]:m[5]])
			if _, ok := resolveClientExpr(rhs, importedClients); ok {
				continue
			}
			copyFrom := ""
			if identOrSelectorRe.MatchString(rhs) {
				copyFrom = rhs
			}
			events = append(events, textEvent{
				offset:       m[2],
				kind:         eventBind,
				scope:        rootScope.scopeAt(m[2]),
				bindName:     name,
				bindCopyFrom: copyFrom,
				bindVal:      textBinding{known: false},
			})
		}
	}

	if sf.Language == "python" {
		// Python tuple unpacking: `ddb, sqs = boto3.client("dynamodb"), boto3.client("sqs")`
		for _, m := range pyTupleAssignRe.FindAllStringSubmatchIndex(cleanText, -1) {
			if parenDepths[m[2]] > 0 {
				continue
			}
			lhsParts := splitTopLevelCommas(cleanText[m[2]:m[3]])
			rhsParts := splitTopLevelCommas(cleanText[m[4]:m[5]])
			sc := rootScope.scopeAt(m[0])
			for i := 0; i < len(lhsParts) && i < len(rhsParts); i++ {
				lhs := strings.TrimSpace(lhsParts[i])
				if lhs == "" {
					continue
				}
				if t, ok := resolveClientExpr(rhsParts[i], nil); ok {
					addFileTarget(t)
					events = append(events, textEvent{
						offset:    m[0],
						kind:      eventBind,
						scope:     sc,
						bindName:  lhs,
						bindVal:   textBinding{known: true, target: t},
						bindClass: strings.HasPrefix(lhs, "self."),
					})
				} else {
					events = append(events, textEvent{
						offset:   m[0],
						kind:     eventBind,
						scope:    sc,
						bindName: lhs,
						bindVal:  textBinding{known: false},
					})
				}
			}
		}

		// Python non-SDK rebinding/shadowing (`x = other_client()`) and variable copies (`alias = ddb`) outside parens.
		for _, m := range pySimpleAssignRe.FindAllStringSubmatchIndex(cleanText, -1) {
			if sdkBoundOffsets[m[2]] || parenDepths[m[2]] > 0 {
				continue
			}
			rhs := strings.TrimSpace(cleanText[m[4]:m[5]])
			if _, ok := resolveClientExpr(rhs, nil); ok {
				continue
			}
			copyFrom := ""
			if identOrSelectorRe.MatchString(rhs) {
				copyFrom = rhs
			}
			events = append(events, textEvent{
				offset:       m[2],
				kind:         eventBind,
				scope:        rootScope.scopeAt(m[2]),
				bindName:     cleanText[m[2]:m[3]],
				bindCopyFrom: copyFrom,
				bindVal:      textBinding{known: false},
			})
		}
	}

	// 3e. Command constructors (`new XxxCommand(...)`).
	for _, m := range commandNewRe.FindAllStringSubmatchIndex(cleanText, -1) {
		events = append(events, textEvent{
			offset:    m[0],
			kind:      eventCommand,
			scope:     rootScope.scopeAt(m[0]),
			cmdName:   cleanText[m[2]:m[3]],
			cmdEnd:    m[1],
			openParen: m[1] - 1,
		})
	}

	// 3f. Receiver method calls (`recv.op(...)` and selector chains like `this.ddb.send(...)`, `self.s3.put_object(...)`).
	for _, m := range methodCallRe.FindAllStringSubmatchIndex(cleanText, -1) {
		recv := cleanText[m[2]:m[3]]
		op := cleanText[m[4]:m[5]]
		if recv == "boto3" || op == "client" || op == "resource" {
			continue
		}
		events = append(events, textEvent{
			offset:     m[0],
			kind:       eventMethodCall,
			scope:      rootScope.scopeAt(m[0]),
			recvChain:  recv,
			methodName: op,
			dotOffset:  m[3],
			openParen:  m[1] - 1,
		})
	}

	// Sort events deterministically by source offset; bindings at the same offset apply before calls.
	// Commands run before their enclosing `.send(` only via look-behind, so process eventCommand before eventMethodCall
	// ONLY for equal offsets; for `.send(new Cmd())`, `.send(` has an earlier offset than `new Cmd()`, so we pre-mark
	// enclosing `.send(` offsets right before replaying!
	handledSendDots := make(map[int]string) // dotOffset of `.send(` -> recvChain
	sendPrefixForCmd := make(map[int]string)
	for _, ev := range events {
		if ev.kind != eventCommand {
			continue
		}
		windowStart := maxInt(0, ev.offset-120)
		prefix := cleanText[windowStart:ev.offset]
		if sm := jsSendPrefixRe.FindStringSubmatchIndex(prefix); len(sm) == 4 {
			recv := prefix[sm[2]:sm[3]]
			dotOff := windowStart + sm[3]
			handledSendDots[dotOff] = recv
			sendPrefixForCmd[ev.offset] = recv
		}
	}

	sort.SliceStable(events, func(i, j int) bool {
		if events[i].offset != events[j].offset {
			return events[i].offset < events[j].offset
		}
		return events[i].kind < events[j].kind
	})

	handledChainedCallDots := make(map[int]bool)

	for _, ev := range events {
		switch ev.kind {
		case eventBind:
			val := ev.bindVal
			if ev.bindCopyFrom != "" {
				if src, ok := ev.scope.lookup(ev.bindCopyFrom); ok {
					val = src
				}
			}
			targetScope := ev.scope
			if ev.bindClass {
				targetScope = ev.scope.enclosingClass()
			}
			targetScope.bindings[ev.bindName] = val

		case eventBoto:
			if ev.botoVar != "" {
				targetScope := ev.scope
				if strings.HasPrefix(ev.botoVar, "self.") {
					targetScope = ev.scope.enclosingClass()
				}
				targetScope.bindings[ev.botoVar] = ev.bindVal
			}
			t := ev.bindVal.target
			lineNum, col := posAt(ev.offset)
			findings = append(findings, Finding{
				File:            sf.RelPath,
				Line:            lineNum,
				Column:          col,
				Language:        sf.Language,
				BridgeID:        t.BridgeID,
				BridgeSlug:      t.BridgeSlug,
				TerraformModule: t.TerraformModule,
				Symbol:          `boto3.client("` + ev.botoSvc + `")`,
				Verdict:         VerdictPassStage1,
				Reason:          "Detected boto3 " + ev.botoSvc + " client.",
				Recommendation:  "Deploy " + t.TerraformModule + " in sidecar_spec topology.",
			})

			// Handle chained inline call: boto3.client("dynamodb", ...).put_item(...)
			openParen := strings.IndexByte(cleanText[ev.offset:ev.botoEnd], '(')
			if openParen >= 0 {
				closeIdx := findMatchingDelim(cleanText, ev.offset+openParen, '(', ')', sf.Language)
				if closeIdx >= 0 && closeIdx+1 < len(cleanText) {
					rest := cleanText[closeIdx+1:]
					if cm := chainedDotMethodRe.FindStringSubmatchIndex(rest); len(cm) == 4 {
						op := rest[cm[2]:cm[3]]
						opOpenParen := closeIdx + 1 + cm[1] - 1
						opAbsStart := closeIdx + 1 + cm[2]
						dotIdx := closeIdx + 1 + strings.IndexByte(rest[:cm[2]], '.')
						handledChainedCallDots[dotIdx] = true
						callText := extractCallText(cleanText, opAbsStart, opOpenParen, sf.Language)
						verdict, canonicalOp, reason, rec := engine.classifyOperation(t, op, callText)
						opLine, opCol := posAt(opAbsStart)
						findings = append(findings, Finding{
							File:            sf.RelPath,
							Line:            opLine,
							Column:          opCol,
							Language:        sf.Language,
							BridgeID:        t.BridgeID,
							BridgeSlug:      t.BridgeSlug,
							TerraformModule: t.TerraformModule,
							Symbol:          ev.botoSvc + "." + op,
							Operation:       canonicalOp,
							Verdict:         verdict,
							Reason:          reason,
							Recommendation:  rec,
						})
					}
				}
			}

		case eventCommand:
			chosen, classifyName, matched := resolveCommandTarget(
				ev.cmdName,
				sendPrefixForCmd[ev.offset],
				ev.scope,
				importedCmds,
				fileTargets,
				fileTargetSet,
				engine,
			)
			if !matched || chosen.BridgeID == "native-gcp" {
				continue
			}
			callText := extractCallText(cleanText, ev.offset, ev.openParen, sf.Language)
			verdict, canonicalOp, reason, rec := engine.classifyOperation(chosen, classifyName, callText)
			lineNum, col := posAt(ev.offset)
			findings = append(findings, Finding{
				File:            sf.RelPath,
				Line:            lineNum,
				Column:          col,
				Language:        sf.Language,
				BridgeID:        chosen.BridgeID,
				BridgeSlug:      chosen.BridgeSlug,
				TerraformModule: chosen.TerraformModule,
				Symbol:          ev.cmdName,
				Operation:       canonicalOp,
				Verdict:         verdict,
				Reason:          reason,
				Recommendation:  rec,
			})

		case eventMethodCall:
			if handledChainedCallDots[ev.dotOffset] {
				continue
			}
			if _, isHandledSend := handledSendDots[ev.dotOffset]; isHandledSend {
				continue
			}
			b, exists := ev.scope.lookup(ev.recvChain)
			if !exists || !b.known || b.target.BridgeID == "native-gcp" {
				continue
			}
			callText := extractCallText(cleanText, ev.offset, ev.openParen, sf.Language)
			// In JS/TS AWS SDK v3, if client.send(cmdVar) dispatches a tracked command variable already classified
			// at its `new XxxCommand(...)` constructor, do not emit a duplicate `.send` finding.
			if sf.Language == "typescript" && ev.methodName == "send" && ev.openParen >= ev.offset {
				if closeIdx := findMatchingDelim(cleanText, ev.openParen, '(', ')', sf.Language); closeIdx > ev.openParen {
					arg := strings.TrimSpace(cleanText[ev.openParen+1 : closeIdx])
					if singleIdentRe.MatchString(arg) {
						if argBinding, ok := ev.scope.lookup(arg); ok && argBinding.isCmdVar {
							continue
						}
					}
				}
			}
			verdict, canonicalOp, reason, rec := engine.classifyOperation(b.target, ev.methodName, callText)
			lineNum, col := posAt(ev.offset)
			findings = append(findings, Finding{
				File:            sf.RelPath,
				Line:            lineNum,
				Column:          col,
				Language:        sf.Language,
				BridgeID:        b.target.BridgeID,
				BridgeSlug:      b.target.BridgeSlug,
				TerraformModule: b.target.TerraformModule,
				Symbol:          ev.recvChain + "." + ev.methodName,
				Operation:       canonicalOp,
				Verdict:         verdict,
				Reason:          reason,
				Recommendation:  rec,
			})
		}
	}

	return findings
}

func resolveCommandTarget(
	cmdName string,
	sendRecv string,
	scope *textScope,
	importedCmds map[string]importedCmd,
	fileTargets []serviceTarget,
	fileTargetSet map[string]bool,
	engine *ruleEngine,
) (serviceTarget, string, bool) {
	classifyName := cmdName
	if ic, ok := importedCmds[cmdName]; ok && ic.OriginalName != "" {
		classifyName = ic.OriginalName
	}

	// 1. Enclosing receiver binding: `recv.send(new XxxCommand(...))`
	if sendRecv != "" && scope != nil {
		if b, exists := scope.lookup(sendRecv); exists {
			if b.known {
				return b.target, classifyName, true
			}
			// Explicitly bound non-SDK receiver (e.g., shadowed variable): do not misattribute.
			return serviceTarget{}, classifyName, false
		}
	}

	// 2. Explicit ES/CommonJS import binding: `import { XxxCommand } from "@aws-sdk/client-..."`
	if ic, ok := importedCmds[cmdName]; ok {
		return ic.Target, classifyName, true
	}

	// 3. Single-bridge file target.
	if len(fileTargets) == 1 {
		return fileTargets[0], classifyName, true
	}

	// 4. Disambiguate manifest operations strictly against active fileTargets (never blindly pick ops[0]).
	norm := normalizeOpName(classifyName)
	if ops, ok := engine.opsByNorm[norm]; ok && len(ops) > 0 {
		if len(fileTargets) > 0 {
			seen := make(map[string]serviceTarget)
			for _, r := range ops {
				if fileTargetSet[r.Target.BridgeSlug] {
					seen[r.Target.BridgeSlug] = r.Target
				}
			}
			if len(seen) == 1 {
				for _, t := range seen {
					return t, classifyName, true
				}
			}
			return serviceTarget{}, classifyName, false
		}
		// No file-level targets detected: accept only if all manifest matches point to a single unambiguous bridge.
		seen := make(map[string]serviceTarget)
		for _, r := range ops {
			seen[r.Target.BridgeSlug] = r.Target
		}
		if len(seen) == 1 {
			for _, t := range seen {
				return t, classifyName, true
			}
		}
	}

	return serviceTarget{}, classifyName, false
}
