package scanner_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/manifests"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/report"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/scanner"
)

func TestScanFailClosedUnknownOperationAndUnrecognizedStatus(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "app.py"), []byte(`import boto3
ddb = boto3.client("dynamodb")
ddb.put_item(TableName="Orders", Item={})
ddb.describe_table(TableName="Orders")
ddb.some_unlisted_operation(TableName="Orders")
ddb.experimental_op(TableName="Orders")
`), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "app.ts"), []byte(`import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
const ddb = new DynamoDBClient({});
await ddb.send(unknownDynamicCommand);
`), 0o644)

	ms := []manifests.Manifest{
		{
			BridgeID:         "aws-dynamodb",
			DisplayName:      "DynamoDB",
			TerraformModules: []string{"//terraform/modules/aws-dynamodb"},
			Operations: []manifests.OperationEntry{
				{
					Operation:  "PutItem",
					SubService: "DynamoDB",
					Plane:      "data",
					Status:     "supported",
					GCPMapping: "Firestore Document.Set",
				},
				{
					Operation:  "DescribeTable",
					SubService: "DynamoDB",
					Plane:      "control_read",
					Status:     "discovery_only",
					GCPMapping: "Synthetic metadata",
				},
				{
					Operation:  "ExperimentalOp",
					SubService: "DynamoDB",
					Plane:      "data",
					Status:     "experimental_unrecognized",
					GCPMapping: "Unverified",
				},
			},
		},
	}

	res, err := scanner.Scan(dir, ms)
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	verdictBySymbol := map[string]string{}
	for _, f := range res.Findings {
		verdictBySymbol[f.Symbol] = f.Verdict
	}

	if got := verdictBySymbol["ddb.put_item"]; got != scanner.VerdictPassStage1 {
		t.Fatalf("ddb.put_item verdict = %q, want %q", got, scanner.VerdictPassStage1)
	}
	if got := verdictBySymbol["ddb.describe_table"]; got != scanner.VerdictPassStage1 {
		t.Fatalf("ddb.describe_table (discovery_only) verdict = %q, want %q", got, scanner.VerdictPassStage1)
	}
	if got := verdictBySymbol["ddb.some_unlisted_operation"]; got != scanner.VerdictUnknownUnverified {
		t.Fatalf("unlisted operation verdict = %q, want %q", got, scanner.VerdictUnknownUnverified)
	}
	if got := verdictBySymbol["ddb.experimental_op"]; got != scanner.VerdictUnknownUnverified {
		t.Fatalf("unrecognized manifest status verdict = %q, want %q", got, scanner.VerdictUnknownUnverified)
	}
	if got := verdictBySymbol["ddb.send"]; got != scanner.VerdictUnknownUnverified {
		t.Fatalf("unresolved ddb.send(unknownDynamicCommand) verdict = %q, want %q", got, scanner.VerdictUnknownUnverified)
	}
	if res.Summary.UnknownUnverified != 3 {
		t.Fatalf("Summary.UnknownUnverified = %d, want 3 (summary=%+v)", res.Summary.UnknownUnverified, res.Summary)
	}
	if res.Summary.ReadinessScore == nil || *res.Summary.ReadinessScore >= 100.0 {
		t.Fatalf("UNKNOWN_UNVERIFIED must lower ReadinessScore below 100%%, got %s", res.Summary.ReadinessScoreString())
	}
}

func TestScanZeroFindingsReportsNAInMarkdownHTMLAndJSON(t *testing.T) {
	dir := t.TempDir()
	// Directory with no scannable source files (like examples/hero-demos).
	_ = os.WriteFile(filepath.Join(dir, "README.md"), []byte("# Demo\n"), 0o644)

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if len(res.ScannedFiles) != 0 || res.Summary.TotalFindings != 0 {
		t.Fatalf("expected 0 scanned files and 0 findings, got files=%d findings=%d", len(res.ScannedFiles), res.Summary.TotalFindings)
	}
	if res.Summary.ReadinessScore != nil || res.Summary.ReadinessScoreString() != "N/A" {
		t.Fatalf("expected nil/N/A ReadinessScore on 0 findings, got %+v", res.Summary)
	}

	md, err := report.Render(res, "markdown")
	if err != nil {
		t.Fatalf("render markdown: %v", err)
	}
	if !strings.Contains(string(md), "**Readiness Score**: N/A") || strings.Contains(string(md), "100.0%") {
		t.Fatalf("expected N/A readiness score in markdown, got:\n%s", string(md))
	}
	if !strings.Contains(string(md), "`UNKNOWN_UNVERIFIED`") {
		t.Fatalf("expected UNKNOWN_UNVERIFIED row in markdown summary, got:\n%s", string(md))
	}

	htmlOut, err := report.Render(res, "html")
	if err != nil {
		t.Fatalf("render html: %v", err)
	}
	if !strings.Contains(string(htmlOut), "Readiness Score:</strong> N/A") || strings.Contains(string(htmlOut), "100.0%") {
		t.Fatalf("expected N/A readiness score in html, got:\n%s", string(htmlOut))
	}

	js, err := report.Render(res, "json")
	if err != nil {
		t.Fatalf("render json: %v", err)
	}
	if !strings.Contains(string(js), `"readinessScore": null`) {
		t.Fatalf("expected null readinessScore in JSON on 0 findings, got:\n%s", string(js))
	}

	// Non-empty directory with scannable files containing zero cloud operations must also return N/A.
	pureDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(pureDir, "hello.go"), []byte("package main\nfunc main() {}\n"), 0o644)
	pureRes, err := scanner.Scan(pureDir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan pureDir failed: %v", err)
	}
	if len(pureRes.ScannedFiles) != 1 || pureRes.Summary.TotalFindings != 0 || pureRes.Summary.ReadinessScore != nil || pureRes.Summary.ReadinessScoreString() != "N/A" {
		t.Fatalf("expected N/A ReadinessScore for 1 scanned file with 0 findings, got %+v", pureRes.Summary)
	}
}

func TestScanGoASTExactImportSegmentsNoSubstringCollision(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "collision.go"), []byte(`package main

import (
	"github.com/aws/aws-sdk-go-v2/service/s3control"
	"github.com/aws/aws-sdk-go-v2/service/s3outposts"
	"github.com/aws/aws-sdk-go-v2/service/kinesisanalytics"
	"github.com/aws/aws-sdk-go-v2/service/ssmincidents"
	"mycorp.com/internal/service/s3"
)

func f(a *s3control.Client, b *s3outposts.Client, c *kinesisanalytics.Client, d *ssmincidents.Client, e *s3.Helper) {
	_, _, _, _, _ = a, b, c, d, e
}
`), 0o644)

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if len(res.Findings) != 0 {
		t.Fatalf("expected 0 findings for non-matching import paths, got %+v", res.Findings)
	}
}

func TestScanGoASTSelectorChainsMultiAssignShadowingAndCallArgs(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "service.go"), []byte(`package main

import (
	"context"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

type Inner struct {
	s3c *s3.Client
}

type Repo struct {
	ddb   *dynamodb.Client
	inner *Inner
}

type OtherClient struct{}

func (OtherClient) Get(string) {}

func (r *Repo) SaveAndQuery(ctx context.Context) {
	_, _ = r.ddb.PutItem(ctx, &dynamodb.PutItemInput{})
	_, _ = r.inner.s3c.SelectObjectContent(ctx, &s3.SelectObjectContentInput{})
}

func multiAssignAndArgs(ctx context.Context, cfg any) {
	blobClient, err := azblob.NewClient("https://acct.blob.core.windows.net", nil, nil)
	_ = err
	_, _ = blobClient.DownloadBuffer(ctx, "c", "b", nil, nil)

	ddbClient, sqsClient := dynamodb.NewFromConfig(cfg), sqs.NewFromConfig(cfg)
	_, _ = ddbClient.GetItem(ctx, &dynamodb.GetItemInput{})
	_, _ = sqsClient.ChangeMessageVisibility(ctx, &sqs.ChangeMessageVisibilityInput{
		VisibilityTimeout: 7200,
	})
}

func firstFunc(c *s3.Client) {
	_, _ = c.GetObject(context.Background(), &s3.GetObjectInput{})
}

func secondFunc(c *OtherClient) {
	// Must NOT inherit c from firstFunc.
	c.Get("https://example.invalid")
}

func shadowedVars(c *dynamodb.Client) {
	_, _ = c.GetItem(context.Background(), &dynamodb.GetItemInput{})
	{
		c := OtherClient{}
		c.Get("shadowed")
	}
	{
		s3 := OtherClient{}
		s3.Get("shadowed-pkg")
	}
	_, _ = c.PutItem(context.Background(), &dynamodb.PutItemInput{})
}
`), 0o644)

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	var sawRepoPut, sawNestedS3Blocker, sawBlobMultiAssign, sawSQSVisibilityWarn, sawDualDDB bool
	for _, f := range res.Findings {
		if f.Symbol == "c.Get" || f.Symbol == "s3.Get" {
			t.Fatalf("variable/package shadowing leaked false positive finding: %+v", f)
		}
		if f.Symbol == "r.ddb.PutItem" && f.Operation == "PutItem" && f.Verdict == scanner.VerdictPassStage1 {
			sawRepoPut = true
		}
		if f.Symbol == "r.inner.s3c.SelectObjectContent" && f.Verdict == scanner.VerdictBlockerUnsupported {
			sawNestedS3Blocker = true
		}
		if f.Symbol == "blobClient.DownloadBuffer" && f.BridgeSlug == "azure-blob-storage" {
			sawBlobMultiAssign = true
		}
		if f.Symbol == "sqsClient.ChangeMessageVisibility" && f.Verdict == scanner.VerdictWarnConfigOrScale {
			sawSQSVisibilityWarn = true
		}
		if f.Symbol == "ddbClient.GetItem" && f.Verdict == scanner.VerdictPassStage1 {
			sawDualDDB = true
		}
	}

	if !sawRepoPut || !sawNestedS3Blocker || !sawBlobMultiAssign || !sawSQSVisibilityWarn || !sawDualDDB {
		t.Fatalf("missing expected Go AST findings: repoPut=%v nestedS3=%v blobMulti=%v sqsWarn=%v dualDDB=%v findings=%+v",
			sawRepoPut, sawNestedS3Blocker, sawBlobMultiAssign, sawSQSVisibilityWarn, sawDualDDB, res.Findings)
	}
}

func TestScanJSMultiLineAttributionScopingAndHighestSeverityPerLine(t *testing.T) {
	dir := t.TempDir()
	// 1. Highest-severity match per line: AppendBlobClient must beat @azure/storage-blob on same line.
	_ = os.WriteFile(filepath.Join(dir, "blob.ts"), []byte(
		`import { AppendBlobClient } from "@azure/storage-blob";`+"\n",
	), 0o644)

	// 2. Multi-service command attribution (no ops[0] misattribution) + multiline call expressions + selector chains + shadowing.
	_ = os.WriteFile(filepath.Join(dir, "multi.ts"), []byte(`import {
  DynamoDBClient,
  PutItemCommand,
  CreateTableCommand,
} from "@aws-sdk/client-dynamodb";
import { S3Client, SelectObjectContentCommand } from "@aws-sdk/client-s3";
import { SQSClient, ChangeMessageVisibilityCommand } from "@aws-sdk/client-sqs";

class OrderService {
  private readonly ddb: DynamoDBClient;
  private readonly s3: S3Client;
  private readonly sqs: SQSClient;

  constructor() {
    this.ddb = new DynamoDBClient({});
    this.s3 = new S3Client({});
    this.sqs = new SQSClient({});
  }

  async run() {
    await this.ddb.send(
      new PutItemCommand({
        TableName: "Orders",
        Item: {},
      })
    );
    await this.ddb.send(new CreateTableCommand({ TableName: "Orders" }));
    await this.s3.send(new SelectObjectContentCommand({ Bucket: "b", Key: "k" }));
    await this.sqs.send(
      new ChangeMessageVisibilityCommand({
        QueueUrl: "q",
        ReceiptHandle: "r",
        VisibilityTimeout: 7200,
      })
    );
  }
}

function f1(client: S3Client) {
  return client.send(new SelectObjectContentCommand({ Bucket: "b", Key: "k" }));
}

function f2(client: HttpClient) {
  // Must NOT inherit S3Client from f1.
  return client.get("https://example.invalid");
}
`), 0o644)

	// 3. Multi-line boto3.client("dynamodb") like examples/quickstart-dynamodb/snippets/python/quickstart.py.
	_ = os.WriteFile(filepath.Join(dir, "quickstart.py"), []byte(`import boto3
ddb = boto3.client(
    "dynamodb",
    endpoint_url="http://127.0.0.1:8081",
)
ddb.put_item(
    TableName="Orders",
    Item={"PK": {"S": "1"}},
)
`), 0o644)

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	var sawAppendWarn, sawCreateTableDDB, sawSQSMultilineWarn, sawPyMultilinePut bool
	for _, f := range res.Findings {
		if f.File == "multi.ts" && f.Symbol == "client.get" {
			t.Fatalf("JS function scope leaked S3Client to f2: %+v", f)
		}
		if f.File == "multi.ts" && strings.HasSuffix(f.Symbol, ".send") {
			t.Fatalf("resolved .send(new ...Command()) should not emit spurious .send finding: %+v", f)
		}
		if f.File == "blob.ts" && f.Symbol == "AppendBlobClient" && f.Verdict == scanner.VerdictWarnConfigOrScale {
			sawAppendWarn = true
		}
		if f.File == "multi.ts" && f.Symbol == "CreateTableCommand" && f.BridgeSlug == "aws-dynamodb" && f.Verdict == scanner.VerdictWarnConfigOrScale {
			sawCreateTableDDB = true
		}
		if f.File == "multi.ts" && f.Symbol == "ChangeMessageVisibilityCommand" && f.Verdict == scanner.VerdictWarnConfigOrScale {
			sawSQSMultilineWarn = true
		}
		if f.File == "quickstart.py" && f.Symbol == "ddb.put_item" && f.Verdict == scanner.VerdictPassStage1 {
			sawPyMultilinePut = true
		}
	}

	if !sawAppendWarn || !sawCreateTableDDB || !sawSQSMultilineWarn || !sawPyMultilinePut {
		t.Fatalf("missing expected JS/text findings: appendWarn=%v createTableDDB=%v sqsMultiline=%v pyMultiline=%v findings=%+v",
			sawAppendWarn, sawCreateTableDDB, sawSQSMultilineWarn, sawPyMultilinePut, res.Findings)
	}
}

func TestScanJSCommandDisambiguationNoOpsZeroMisattribution(t *testing.T) {
	dir := t.TempDir()
	// File uses Azure Cosmos (TableClient) and AWS S3, NOT DynamoDB.
	// CreateTable exists in BOTH aws-dynamodb (alphabetically first -> ops[0]) and azure-cosmos-nosql.
	// A standalone CreateTableCommand in a Cosmos+S3 file must NOT be misattributed to aws-dynamodb via ops[0].
	_ = os.WriteFile(filepath.Join(dir, "cosmos_s3.ts"), []byte(`import { TableClient } from "@azure/data-tables";
import { S3Client } from "@aws-sdk/client-s3";
const t = new TableClient("https://example.invalid", "orders");
const s3 = new S3Client({});
const cmd = new CreateTableCommand({});
`), 0o644)

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	for _, f := range res.Findings {
		if f.Symbol == "CreateTableCommand" && f.BridgeSlug == "aws-dynamodb" {
			t.Fatalf("CreateTableCommand was misattributed to aws-dynamodb via ops[0]: %+v", f)
		}
	}
}

func TestScanJSAndPythonScopingDestructuringAndKeywordArgs(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "scoped.ts"), []byte(`import { DynamoDBClient, PutItemCommand } from "@aws-sdk/client-dynamodb";
import { S3Client, SelectObjectContentCommand } from "@aws-sdk/client-s3";

function onlyParam(client: S3Client) {
  return client.send(new SelectObjectContentCommand({ Bucket: "b", Key: "k" }));
}

function noParam() {
  // Parameter client from onlyParam must NOT leak to rootScope/noParam.
  client.get("https://example.invalid");
}

const [ddb, s3c] = [new DynamoDBClient({}), new S3Client({})];
await ddb.send(new PutItemCommand({ TableName: "Orders", Item: {} }));
await s3c.send(new SelectObjectContentCommand({ Bucket: "b", Key: "k" }));

const clients = { ddb: new DynamoDBClient({}) };
await clients.ddb.send(new PutItemCommand({ TableName: "Orders", Item: {} }));
`), 0o644)

	_ = os.WriteFile(filepath.Join(dir, "kwargs.py"), []byte(`import boto3
ddb = boto3.client("dynamodb")
helper(
    ddb="not-a-client",
)
ddb.put_item(TableName="Orders", Item={})
`), 0o644)

	res, err := scanner.Scan(dir, loadTestManifests(t))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	var sawPyPut, sawDestructS3 int
	for _, f := range res.Findings {
		if f.File == "scoped.ts" && f.Symbol == "client.get" {
			t.Fatalf("parameter leaked to parameterless function noParam: %+v", f)
		}
		if f.File == "scoped.ts" && f.Symbol == "SelectObjectContentCommand" && f.Verdict == scanner.VerdictBlockerUnsupported {
			sawDestructS3++
		}
		if f.File == "kwargs.py" && f.Symbol == "ddb.put_item" && f.Verdict == scanner.VerdictPassStage1 {
			sawPyPut++
		}
	}
	if sawPyPut != 1 {
		t.Fatalf("Python keyword arg overwrote ddb binding: sawPyPut=%d findings=%+v", sawPyPut, res.Findings)
	}
	if sawDestructS3 < 2 {
		t.Fatalf("expected SelectObjectContentCommand from both param and array destructuring, got %d", sawDestructS3)
	}
}
