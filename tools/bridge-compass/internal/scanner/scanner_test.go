package scanner_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/manifests"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/scanner"
)

func loadTestManifests(t *testing.T) []manifests.Manifest {
	t.Helper()
	ms, err := manifests.Load("", ".")
	if err != nil {
		t.Fatalf("load manifests: %v", err)
	}
	return ms
}

func TestScan5LanguagesAnd4Tiers(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{
		"app.py": `import pymongo, boto3
m = pymongo.MongoClient("mongodb://localhost")
ddb = boto3.client("dynamodb")
ddb.put_item(TableName="Orders", Item={"PK": {"S": "1"}})
ddb.transact_write_items(TransactItems=[])
sqs = boto3.client("sqs")
sqs.change_message_visibility(QueueUrl="q", ReceiptHandle="r", VisibilityTimeout=7200)
s3 = boto3.client("s3")
s3.select_object_content(Bucket="b", Key="k", Expression="SELECT * FROM s3object")
`,
		"worker.ts":   `import { SQSClient, SendMessageCommand } from "@aws-sdk/client-sqs"; const c = new SQSClient({}); c.send(new SendMessageCommand({}));`,
		"Orders.java": `import software.amazon.awssdk.services.dynamodb.DynamoDbClient; class Orders { DynamoDbClient c = DynamoDbClient.create(); }`,
		"Storage.cs":  `using Azure.Storage.Blobs; class Storage { void Run(BlobClient b) { b.UploadAsync("a"); } }`,
		"main.go":     "package main\nimport \"github.com/aws/aws-sdk-go-v2/service/s3\"\nfunc f(c *s3.Client) { _ = c }\n",
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	if res.Summary.PassNativeGCP == 0 || res.Summary.PassStage1 == 0 ||
		res.Summary.WarnConfigOrScale == 0 || res.Summary.BlockerUnsupported == 0 {
		t.Fatalf("expected all 4 verdicts, got %+v", res.Summary)
	}

	seenSlugs := map[string]bool{}
	for _, b := range res.Bridges {
		seenSlugs[b.BridgeSlug] = true
	}
	for _, want := range []string{"aws-dynamodb", "aws-sqs-sns", "azure-blob-storage", "aws-s3-advanced", "firestore-mongodb"} {
		if !seenSlugs[want] {
			t.Fatalf("missing bridgeSlug %q in %+v", want, res.Bridges)
		}
	}
}

func TestScanSkipsBinaryAndVendorAndIsDeterministic(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "app.py"), []byte("import boto3\nboto3.client('dynamodb')\n"), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "blob.bin"), []byte("\x00\xffselect_object_content\x00"), 0o644)
	nm := filepath.Join(dir, "node_modules", "pkg")
	_ = os.MkdirAll(nm, 0o755)
	_ = os.WriteFile(filepath.Join(nm, "index.js"), []byte("s3.select_object_content()\n"), 0o644)

	ms := loadTestManifests(t)
	r1, err := scanner.Scan(dir, ms)
	if err != nil {
		t.Fatalf("scan 1: %v", err)
	}
	r2, err := scanner.Scan(dir, ms)
	if err != nil {
		t.Fatalf("scan 2: %v", err)
	}
	for _, f := range r1.Findings {
		if f.File == "blob.bin" || filepath.Base(filepath.Dir(f.File)) == "pkg" {
			t.Fatalf("unexpected finding in skipped file: %+v", f)
		}
	}
	if len(r1.Findings) != len(r2.Findings) || r1.Summary.ReadinessScoreString() != r2.Summary.ReadinessScoreString() {
		t.Fatalf("non-deterministic scan results")
	}
}

func TestScanEmptyDirAndIaC(t *testing.T) {
	empty := t.TempDir()
	ms := loadTestManifests(t)
	res, err := scanner.Scan(empty, ms)
	if err != nil {
		t.Fatalf("empty scan: %v", err)
	}
	if len(res.Findings) != 0 || res.Summary.ReadinessScore != nil || res.Summary.ReadinessScoreString() != "N/A" {
		t.Fatalf("unexpected empty scan result: %+v", res)
	}

	iac := t.TempDir()
	_ = os.WriteFile(filepath.Join(iac, "main.tf"), []byte(`resource "aws_dynamodb_table" "t" {}
resource "aws_sqs_queue" "q" {}
resource "azurerm_storage_account" "s" {}
`), 0o644)
	_ = os.WriteFile(filepath.Join(iac, "template.yaml"), []byte("Resources:\n  MyBucket:\n    Type: AWS::S3::Bucket\n"), 0o644)
	resIaC, err := scanner.Scan(iac, ms)
	if err != nil {
		t.Fatalf("IaC scan: %v", err)
	}
	seen := map[string]bool{}
	for _, b := range resIaC.Bridges {
		seen[b.BridgeSlug] = true
	}
	for _, want := range []string{"aws-dynamodb", "aws-sqs-sns", "azure-blob-storage", "aws-s3-advanced"} {
		if !seen[want] {
			t.Fatalf("IaC scan missed %q", want)
		}
	}
}

func TestScanAppendAndPageBlobNotShadowed(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "blobs.cs"), []byte(
		"class B {\n  void Run(AppendBlobClient a, PageBlobClient p) {}\n}\n",
	), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "append.ts"), []byte(
		"const a = new AppendBlobClient('https://example.invalid/a');\nconst p = new PageBlobClient('https://example.invalid/p');\n",
	), 0o644)

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	foundAppend := false
	foundPage := false
	for _, f := range res.Findings {
		if f.Symbol == "AppendBlobClient" {
			foundAppend = true
			if f.Verdict != scanner.VerdictWarnConfigOrScale {
				t.Fatalf("expected WARN_CONFIG_OR_SCALE for AppendBlobClient, got %s", f.Verdict)
			}
		}
		if f.Symbol == "PageBlobClient" {
			foundPage = true
			if f.Verdict != scanner.VerdictWarnConfigOrScale {
				t.Fatalf("expected WARN_CONFIG_OR_SCALE for PageBlobClient, got %s", f.Verdict)
			}
		}
	}
	if !foundAppend || !foundPage {
		t.Fatalf("expected both AppendBlobClient and PageBlobClient findings, got %+v", res.Findings)
	}
}

func TestScanSameLineMultiBridgeAndClientSignatures(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "multi.ts"), []byte(
		`import { SQSClient } from "@aws-sdk/client-sqs"; import { S3Client } from "@aws-sdk/client-s3"; const ddb = new DynamoDBClient({}); const k = new KMSClient({}); const s = new SSMClient({});`+"\n",
	), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "clients.py"), []byte(
		"t = TableClient(endpoint='https://example.invalid', credential='x')\nt.create_table('orders')\nb = BlobContainerClient(account_url='https://example.invalid', container_name='c')\n",
	), 0o644)

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	seen := map[string]bool{}
	for _, b := range res.Bridges {
		seen[b.BridgeSlug] = true
	}
	for _, want := range []string{"aws-sqs-sns", "aws-s3-advanced", "aws-dynamodb", "secrets-config-kms", "azure-cosmos-nosql", "azure-blob-storage"} {
		if !seen[want] {
			t.Fatalf("missing bridgeSlug %q in %+v", want, res.Bridges)
		}
	}
	foundTableCall := false
	for _, f := range res.Findings {
		if f.Symbol == "t.create_table" && f.BridgeSlug == "azure-cosmos-nosql" {
			foundTableCall = true
		}
	}
	if !foundTableCall {
		t.Fatalf("expected bare Python assignment method binding t.create_table, got %+v", res.Findings)
	}
}

func TestScanStripsCommentsAndDocstringsPreservingURLStrings(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "comments.py"), []byte(`"""
Docstring mentioning boto3.client("dynamodb") and SQSClient
"""
'''Single-line docstring DynamoDBClient'''
x = "hello" # trailing comment boto3.client("s3")
ep = "https://sqs.us-east-1.amazonaws.com/123/q" # inline comment KMSClient
`), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "comments.ts"), []byte(`/*
 * Multi-line block comment SQSClient
 * const x = new DynamoDBClient({});
 */
const ep = "https://example.com/api"; // trailing DynamoDBClient
const c = /* S3Client */ new SQSClient({ endpoint: "https://sqs.us-east-1.amazonaws.com" }); const ok = "https://example.com"; const k = new KMSClient({});
`), 0o644)

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if len(res.Findings) != 2 {
		t.Fatalf("expected exactly 2 findings (SQSClient and KMSClient in comments.ts), got %d: %+v", len(res.Findings), res.Findings)
	}
	if res.Findings[0].File != "comments.ts" || res.Findings[0].Symbol != "SQSClient" || res.Findings[1].Symbol != "KMSClient" {
		t.Fatalf("unexpected findings: %+v", res.Findings)
	}
}

func TestScanRejectsBinaryWithNULAfter8KiB(t *testing.T) {
	dir := t.TempDir()
	payload := strings.Repeat("# padding\n", 1000) + "\x00boto3.client('dynamodb')\n"
	_ = os.WriteFile(filepath.Join(dir, "late_binary.py"), []byte(payload), 0o644)

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if len(res.ScannedFiles) != 0 || len(res.Findings) != 0 {
		t.Fatalf("expected late_binary.py with NUL after 8 KiB to be skipped, got files=%v findings=%+v", res.ScannedFiles, res.Findings)
	}
}

func TestScanTier2GenAIBedrockAndAzureOpenAI(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{
		"ai.py": `import boto3
from openai import AzureOpenAI
br = boto3.client("bedrock-runtime")
br.converse(modelId="anthropic.claude-sonnet-4-20250514-v1:0", messages=[])
br.create_model_customization_job(jobName="tune")
aoai = AzureOpenAI(azure_endpoint="https://example.openai.azure.com", api_version="2024-10-21")
`,
		"ai.ts":   `import { BedrockRuntimeClient, ConverseCommand } from "@aws-sdk/client-bedrock-runtime"; const c = new BedrockRuntimeClient({}); c.send(new ConverseCommand({}));`,
		"Ai.java": `import software.amazon.awssdk.services.bedrockruntime.BedrockRuntimeClient; class Ai { BedrockRuntimeClient c = BedrockRuntimeClient.create(); }`,
		"Ai.cs":   `using Azure.AI.OpenAI; class Ai { void Run(AzureOpenAIClient c) { _ = c; } }`,
		"ai.go":   "package main\nimport \"github.com/aws/aws-sdk-go-v2/service/bedrockruntime\"\nimport \"github.com/Azure/azure-sdk-for-go/sdk/ai/azopenai\"\nfunc f(b *bedrockruntime.Client, a *azopenai.Client) { _, _ = b, a }\n",
		"ai.tf":   "resource \"aws_bedrock_guardrail\" \"g\" {}\nresource \"azurerm_cognitive_deployment\" \"d\" {}\n",
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if len(res.Bridges) != 1 || res.Bridges[0].BridgeSlug != "genai-bedrock-aoai" {
		t.Fatalf("expected single genai-bedrock-aoai bridge summary, got %+v", res.Bridges)
	}
	if res.Summary.PassStage1 == 0 || res.Summary.BlockerUnsupported == 0 {
		t.Fatalf("expected both PASS_STAGE1 and BLOCKER_UNSUPPORTED findings, got %+v", res.Summary)
	}
	seenFiles := map[string]bool{}
	for _, f := range res.Findings {
		seenFiles[f.File] = true
	}
	for name := range files {
		if !seenFiles[name] {
			t.Fatalf("expected finding in %s, got %+v", name, res.Findings)
		}
	}
}

func TestScanTier2WorkflowsStepFunctions(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{
		"flow.py": `import boto3
sfn = boto3.client("stepfunctions")
sfn.start_execution(stateMachineArn="arn:aws:states:us-east-1:123456789012:stateMachine:order-saga", input='{"orderId":"1"}')
sfn.create_state_machine(name="order-saga", definition="{}", roleArn="arn:aws:iam::123456789012:role/r")
`,
		"flow.ts":   `import { SFNClient, StartExecutionCommand } from "@aws-sdk/client-sfn"; const c = new SFNClient({}); c.send(new StartExecutionCommand({ stateMachineArn: "arn:aws:states:us-east-1:123456789012:stateMachine:order" }));`,
		"Flow.java": `import software.amazon.awssdk.services.sfn.SfnClient; class Flow { SfnClient c = SfnClient.create(); }`,
		"Flow.cs":   `using Amazon.StepFunctions; using Microsoft.DurableTask.Client; class Flow { void Run(AmazonStepFunctionsClient sfn, DurableTaskClient dt) { _, _ = sfn, dt; } }`,
		"flow.go":   "package main\nimport \"github.com/aws/aws-sdk-go-v2/service/sfn\"\nfunc f(c *sfn.Client) { _ = c }\n",
		"flow.tf":   "resource \"aws_sfn_state_machine\" \"saga\" {}\nresource \"azurerm_logic_app_workflow\" \"la\" {}\n",
		"cfn.yaml":  "Resources:\n  Saga:\n    Type: AWS::StepFunctions::StateMachine\n",
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if len(res.Bridges) != 1 || res.Bridges[0].BridgeSlug != "workflows-stepfunctions" {
		t.Fatalf("expected single workflows-stepfunctions bridge summary, got %+v", res.Bridges)
	}
	if res.Summary.PassStage1 == 0 || res.Summary.WarnConfigOrScale == 0 {
		t.Fatalf("expected both PASS_STAGE1 and WARN_CONFIG_OR_SCALE findings, got %+v", res.Summary)
	}
	seenFiles := map[string]bool{}
	for _, f := range res.Findings {
		seenFiles[f.File] = true
	}
	for name := range files {
		if !seenFiles[name] {
			t.Fatalf("expected finding in %s, got %+v", name, res.Findings)
		}
	}
}

func TestScanTier2IdentityCognitoAndEntra(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{
		"auth.py": `import boto3
import msal
idp = boto3.client("cognito-idp")
idp.initiate_auth(AuthFlow="USER_SRP_AUTH", ClientId="c1", AuthParameters={"USERNAME": "alice"})
idp.create_user_pool(PoolName="users")
app = msal.ConfidentialClientApplication("cid", authority="https://login.microsoftonline.com/tid")
`,
		"auth.ts":     `import { CognitoIdentityProviderClient, InitiateAuthCommand } from "@aws-sdk/client-cognito-identity-provider"; import { ConfidentialClientApplication } from "@azure/msal-node"; const c = new CognitoIdentityProviderClient({}); c.send(new InitiateAuthCommand({ AuthFlow: "USER_PASSWORD_AUTH", ClientId: "c1" })); const m = new ConfidentialClientApplication({ auth: { clientId: "cid", authority: "https://login.microsoftonline.com/tid" } });`,
		"Auth.java":   `import software.amazon.awssdk.services.cognitoidentityprovider.CognitoIdentityProviderClient; import com.microsoft.aad.msal4j.ConfidentialClientApplication; class Auth { CognitoIdentityProviderClient c = CognitoIdentityProviderClient.create(); }`,
		"Auth.cs":     `using Amazon.CognitoIdentityProvider; using Microsoft.Identity.Web; class Auth { void Run(AmazonCognitoIdentityProviderClient c) { _ = c; } }`,
		"auth.go":     "package main\nimport \"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider\"\nimport \"github.com/AzureAD/microsoft-authentication-library-for-go/apps/confidential\"\nfunc f(c *cognitoidentityprovider.Client, m confidential.Client) { _, _ = c, m }\n",
		"auth.tf":     "resource \"aws_cognito_user_pool\" \"users\" {}\nresource \"azurerm_aadb2c_directory\" \"b2c\" {}\n",
		"cfn.yaml":    "Resources:\n  UserPool:\n    Type: AWS::Cognito::UserPool\n",
		"bicep.bicep": "resource b2c 'Microsoft.AzureActiveDirectory/b2cDirectories@2021-04-01' = {}\n",
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if len(res.Bridges) != 1 || res.Bridges[0].BridgeSlug != "identity-cognito-entra" {
		t.Fatalf("expected single identity-cognito-entra bridge summary, got %+v", res.Bridges)
	}
	if res.Summary.PassStage1 == 0 || res.Summary.WarnConfigOrScale == 0 {
		t.Fatalf("expected both PASS_STAGE1 and WARN_CONFIG_OR_SCALE findings, got %+v", res.Summary)
	}
	seenFiles := map[string]bool{}
	seenSrpWarn := false
	seenCreatePoolWarn := false
	for _, f := range res.Findings {
		seenFiles[f.File] = true
		if f.Operation == "InitiateAuth" && f.Verdict == scanner.VerdictWarnConfigOrScale && strings.Contains(f.Reason, "USER_SRP_AUTH") {
			seenSrpWarn = true
		}
		if f.Operation == "CreateUserPool" && f.Verdict == scanner.VerdictWarnConfigOrScale {
			seenCreatePoolWarn = true
		}
	}
	if !seenSrpWarn || !seenCreatePoolWarn {
		t.Fatalf("expected USER_SRP_AUTH and CreateUserPool warnings, got %+v", res.Findings)
	}
	for name := range files {
		if !seenFiles[name] {
			t.Fatalf("expected finding in %s, got %+v", name, res.Findings)
		}
	}
}

func TestScanCategory0AvailableAndDDLGuardedWithRemediation(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "app.py"), []byte(
		"import boto3\nddb = boto3.client(\"dynamodb\")\nddb.put_item(TableName=\"T\", Item={})\nddb.create_table(TableName=\"T\")\nddb.restore_table_from_backup(TargetTableName=\"T\")\n",
	), 0o644)

	ms := []manifests.Manifest{
		{
			BridgeID:         "aws-dynamodb",
			DisplayName:      "DynamoDB",
			TerraformModules: []string{"//terraform/modules/aws-dynamodb"},
			LifecycleStatus:  "maintenance_category0_available",
			Category0Target: &manifests.Category0Target{
				TargetService: "Cloud Firestore Enterprise Native API",
				MinSDKVersion: "2.19.0",
				GuidePath:     "docs/playbooks/stage1-to-stage3-evolution.md",
			},
			Operations: []manifests.OperationEntry{
				{
					Operation:  "PutItem",
					SubService: "DynamoDB",
					Plane:      "data",
					Status:     "supported",
					GCPMapping: "Firestore Document.Set",
				},
				{
					Operation:  "CreateTable",
					SubService: "DynamoDB",
					Plane:      "control_write",
					Status:     "ddl_guarded",
					GCPMapping: "Terraform DDL",
				},
				{
					Operation:   "RestoreTableFromBackup",
					SubService:  "DynamoDB",
					Plane:       "control_write",
					Status:      "unsupported",
					GCPMapping:  "Native Firestore Restore",
					Remediation: "Use native Cloud Firestore PITR restore via Terraform or gcloud.",
				},
			},
		},
	}

	res, err := scanner.Scan(dir, ms)
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if res.Summary.PassNativeGCP == 0 || res.Summary.PassStage1 != 0 {
		t.Fatalf("expected PASS_STAGE1 findings to reclassify to PASS_NATIVE_GCP, got %+v", res.Summary)
	}
	var sawNative, sawGuarded, sawUnsupported bool
	for _, f := range res.Findings {
		switch f.Operation {
		case "PutItem":
			if f.Verdict == scanner.VerdictPassNativeGCP && strings.Contains(f.Recommendation, "Cloud Firestore Enterprise Native API") {
				sawNative = true
			}
		case "CreateTable":
			if f.Verdict == scanner.VerdictWarnConfigOrScale && strings.Contains(f.Reason, "ddl_guarded") {
				sawGuarded = true
			}
		case "RestoreTableFromBackup":
			if f.Verdict == scanner.VerdictBlockerUnsupported && strings.Contains(f.Recommendation, "native Cloud Firestore PITR restore") {
				sawUnsupported = true
			}
		}
	}
	if !sawNative || !sawGuarded || !sawUnsupported {
		t.Fatalf("missing expected Category 0 / ddl_guarded / remediation findings: native=%v guarded=%v unsupported=%v findings=%+v", sawNative, sawGuarded, sawUnsupported, res.Findings)
	}
}

func TestScanTransactWriteItemsRecommendsCanonicalBackendProfiles(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "tx.py"), []byte(
		"import boto3\nddb = boto3.client(\"dynamodb\")\nddb.transact_write_items(TransactItems=[])\n",
	), 0o644); err != nil {
		t.Fatalf("write tx.py: %v", err)
	}

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	kebabRe := regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
	quotedRe := regexp.MustCompile(`"([^"]+)"`)
	allowedNoSQLProfiles := map[string]bool{
		"firestore-native": true,
		"cloud-spanner":    true,
		"cloud-bigtable":   true,
	}

	found := false
	for _, f := range res.Findings {
		if f.Operation != "TransactWriteItems" {
			continue
		}
		found = true
		if f.Verdict != scanner.VerdictWarnConfigOrScale {
			t.Fatalf("expected WARN_CONFIG_OR_SCALE for TransactWriteItems, got %s", f.Verdict)
		}
		for _, want := range []string{`backend_profile = "cloud-spanner"`, `"firestore-native"`, `"cloud-bigtable"`} {
			if !strings.Contains(f.Recommendation, want) {
				t.Fatalf("TransactWriteItems recommendation missing %s: %q", want, f.Recommendation)
			}
		}
		for _, bad := range []string{`"spanner"`, `"firestore_enterprise"`, `firestore_enterprise`, `"bigtable"`} {
			if strings.Contains(f.Recommendation, bad) {
				t.Fatalf("TransactWriteItems recommendation contains non-canonical backend_profile %s: %q", bad, f.Recommendation)
			}
		}
		matches := quotedRe.FindAllStringSubmatch(f.Recommendation, -1)
		if len(matches) == 0 {
			t.Fatalf("expected quoted backend_profile values in recommendation: %q", f.Recommendation)
		}
		for _, m := range matches {
			val := m[1]
			if !kebabRe.MatchString(val) || !allowedNoSQLProfiles[val] {
				t.Fatalf("quoted backend_profile %q is not a valid canonical NoSQL profile in %q", val, f.Recommendation)
			}
		}
	}
	if !found {
		t.Fatalf("expected TransactWriteItems finding, got %+v", res.Findings)
	}
}
