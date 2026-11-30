package frameworks_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	awsv1 "github.com/aws/aws-sdk-go/aws"
	awscredsv1 "github.com/aws/aws-sdk-go/aws/credentials"
	awssessv1 "github.com/aws/aws-sdk-go/aws/session"
	ddbv1 "github.com/aws/aws-sdk-go/service/dynamodb"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"gocloud.dev/blob/s3blob"
	"gocloud.dev/docstore/awsdynamodb"
	"gocloud.dev/pubsub"
	"gocloud.dev/pubsub/awssnssqs"
)

type nonSeekableReader struct {
	r io.Reader
}

func (n nonSeekableReader) Read(p []byte) (int, error) {
	return n.r.Read(p)
}

type headerCaptureTransport struct {
	base     http.RoundTripper
	mu       sync.Mutex
	headers  []http.Header
	statuses []int
}

func (t *headerCaptureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if resp != nil {
		t.mu.Lock()
		t.headers = append(t.headers, resp.Header.Clone())
		t.statuses = append(t.statuses, resp.StatusCode)
		t.mu.Unlock()
	}
	return resp, err
}

func (t *headerCaptureTransport) last() (int, http.Header) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.statuses) == 0 {
		return 0, nil
	}
	return t.statuses[len(t.statuses)-1], t.headers[len(t.headers)-1]
}

func loadAWSConfig(t *testing.T, httpClient *http.Client) aws.Config {
	t.Helper()
	region := os.Getenv("AWS_REGION")
	if region == "" {
		region = "us-east-1"
	}
	opts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(region),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
	}
	if httpClient != nil {
		opts = append(opts, awsconfig.WithHTTPClient(httpClient))
	}
	cfg, err := awsconfig.LoadDefaultConfig(context.Background(), opts...)
	if err != nil {
		t.Fatalf("LoadDefaultConfig: %v", err)
	}
	return cfg
}

func runID() string {
	return os.Getenv("FRAMEWORKS_RUN_ID")
}

func TestDynamoDBAttributeValueSetsAndExpressionBuilder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cfg := loadAWSConfig(t, nil)
	ddb := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(os.Getenv("FRAMEWORKS_DDB_ENDPOINT"))
	})

	tbl := "fw-go-av-" + runID()
	if _, err := ddb.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(tbl),
		AttributeDefinitions: []ddbtypes.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		},
		KeySchema: []ddbtypes.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: ddbtypes.KeyTypeRange},
		},
		BillingMode: ddbtypes.BillingModePayPerRequest,
	}); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}

	type record struct {
		PK     string   `dynamodbav:"pk"`
		SK     string   `dynamodbav:"sk"`
		Tier   string   `dynamodbav:"tier"`
		Scores []int    `dynamodbav:"scores,numberset"`
		Tokens [][]byte `dynamodbav:"tokens,binaryset"`
	}

	in := record{
		PK:     "tenant#go",
		SK:     "item#1",
		Tier:   "gold",
		Scores: []int{10, 20, 30},
		Tokens: [][]byte{[]byte("tok-a"), []byte("tok-b")},
	}
	avItem, err := attributevalue.MarshalMap(in)
	if err != nil {
		t.Fatalf("MarshalMap: %v", err)
	}
	if _, err := ddb.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(tbl),
		Item:      avItem,
	}); err != nil {
		t.Fatalf("PutItem: %v", err)
	}

	// Update via expression.Builder
	upd := expression.Set(expression.Name("tier"), expression.Value("platinum"))
	updExpr, err := expression.NewBuilder().WithUpdate(upd).Build()
	if err != nil {
		t.Fatalf("expression update build: %v", err)
	}
	if _, err := ddb.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(tbl),
		Key: map[string]ddbtypes.AttributeValue{
			"pk": &ddbtypes.AttributeValueMemberS{Value: "tenant#go"},
			"sk": &ddbtypes.AttributeValueMemberS{Value: "item#1"},
		},
		UpdateExpression:          updExpr.Update(),
		ExpressionAttributeNames:  updExpr.Names(),
		ExpressionAttributeValues: updExpr.Values(),
	}); err != nil {
		t.Fatalf("UpdateItem: %v", err)
	}

	// Query via expression.Builder with filter + projection
	keyCond := expression.Key("pk").Equal(expression.Value("tenant#go"))
	filt := expression.Name("tier").Equal(expression.Value("platinum"))
	proj := expression.NamesList(expression.Name("pk"), expression.Name("sk"), expression.Name("tier"), expression.Name("scores"), expression.Name("tokens"))
	qExpr, err := expression.NewBuilder().WithKeyCondition(keyCond).WithFilter(filt).WithProjection(proj).Build()
	if err != nil {
		t.Fatalf("expression query build: %v", err)
	}
	qOut, err := ddb.Query(ctx, &dynamodb.QueryInput{
		TableName:                 aws.String(tbl),
		KeyConditionExpression:    qExpr.KeyCondition(),
		FilterExpression:          qExpr.Filter(),
		ProjectionExpression:      qExpr.Projection(),
		ExpressionAttributeNames:  qExpr.Names(),
		ExpressionAttributeValues: qExpr.Values(),
	})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(qOut.Items) != 1 {
		t.Fatalf("expected 1 queried item, got %d", len(qOut.Items))
	}

	var got record
	if err := attributevalue.UnmarshalMap(qOut.Items[0], &got); err != nil {
		t.Fatalf("UnmarshalMap: %v", err)
	}
	if got.Tier != "platinum" || len(got.Scores) != 3 || len(got.Tokens) != 2 {
		t.Fatalf("unexpected unmarshaled record: %+v", got)
	}
}

func TestS3ManagerUploaderStreamingAndConcurrentRangeDownloader(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cfg := loadAWSConfig(t, nil)
	s3Client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(os.Getenv("FRAMEWORKS_S3_ENDPOINT"))
		o.UsePathStyle = true
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenSupported
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})

	bucket := "fw-go-s3-" + runID()
	if _, err := s3Client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}

	// >5 MiB non-seekable io.Reader upload (no Content-Length) via manager.Uploader
	payload := bytes.Repeat([]byte("go-s3-manager-streaming-"), 262144) // 6,291,456 bytes (6 MiB)
	uploader := manager.NewUploader(s3Client, func(u *manager.Uploader) {
		u.PartSize = 5 * 1024 * 1024
		u.Concurrency = 2
	})
	upRes, err := uploader.Upload(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String("stream.bin"),
		Body:   nonSeekableReader{r: bytes.NewReader(payload)},
	}, func(u *manager.Uploader) {
		u.ClientOptions = append(u.ClientOptions, func(o *s3.Options) {
			o.APIOptions = append(o.APIOptions, v4.SwapComputePayloadSHA256ForUnsignedPayloadMiddleware)
		})
	})
	if err != nil {
		t.Fatalf("manager.Upload: %v", err)
	}
	if upRes.ETag == nil || *upRes.ETag == "" {
		t.Fatal("expected ETag from manager.Uploader")
	}

	// Concurrent range-GET download via manager.Downloader
	buf := manager.NewWriteAtBuffer(make([]byte, len(payload)))
	downloader := manager.NewDownloader(s3Client, func(d *manager.Downloader) {
		d.PartSize = 2 * 1024 * 1024
		d.Concurrency = 3
	})
	n, err := downloader.Download(ctx, buf, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String("stream.bin"),
	})
	if err != nil {
		t.Fatalf("manager.Download: %v", err)
	}
	if int(n) != len(payload) || !bytes.Equal(buf.Bytes(), payload) {
		t.Fatalf("downloaded bytes mismatch: got=%d want=%d", n, len(payload))
	}
}

func TestGoCloudDevDocstorePubsubAndBlob(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cfg := loadAWSConfig(t, nil)

	// 1. gocloud.dev/blob/s3blob
	s3Client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(os.Getenv("FRAMEWORKS_S3_ENDPOINT"))
		o.UsePathStyle = true
	})
	bktName := "fw-gocloud-bkt-" + runID()
	if _, err := s3Client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bktName)}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	bkt, err := s3blob.OpenBucketV2(ctx, s3Client, bktName, nil)
	if err != nil {
		t.Fatalf("s3blob.OpenBucketV2: %v", err)
	}
	defer bkt.Close()
	if err := bkt.WriteAll(ctx, "hello.txt", []byte("gocloud-blob-ok"), nil); err != nil {
		t.Fatalf("blob WriteAll: %v", err)
	}
	gotBlob, err := bkt.ReadAll(ctx, "hello.txt")
	if err != nil || string(gotBlob) != "gocloud-blob-ok" {
		t.Fatalf("blob ReadAll = (%q, %v)", string(gotBlob), err)
	}

	// 2. gocloud.dev/pubsub/awssnssqs
	sqsClient := sqs.NewFromConfig(cfg, func(o *sqs.Options) {
		o.BaseEndpoint = aws.String(os.Getenv("FRAMEWORKS_SQS_ENDPOINT"))
	})
	cq, err := sqsClient.CreateQueue(ctx, &sqs.CreateQueueInput{
		QueueName: aws.String("fw-gocloud-q-" + runID()),
	})
	if err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	topic := awssnssqs.OpenSQSTopicV2(ctx, sqsClient, aws.ToString(cq.QueueUrl), nil)
	defer topic.Shutdown(ctx)
	sub := awssnssqs.OpenSubscriptionV2(ctx, sqsClient, aws.ToString(cq.QueueUrl), &awssnssqs.SubscriptionOptions{
		WaitTime: 1 * time.Second,
	})
	defer sub.Shutdown(ctx)

	if err := topic.Send(ctx, &pubsub.Message{Body: []byte("gocloud-pubsub-" + runID())}); err != nil {
		t.Fatalf("pubsub Send: %v", err)
	}
	msg, err := sub.Receive(ctx)
	if err != nil {
		t.Fatalf("pubsub Receive: %v", err)
	}
	if string(msg.Body) != "gocloud-pubsub-"+runID() {
		t.Fatalf("pubsub body = %q", string(msg.Body))
	}
	msg.Ack()

	// 3. gocloud.dev/docstore/awsdynamodb
	ddbV2 := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(os.Getenv("FRAMEWORKS_DDB_ENDPOINT"))
	})
	docTbl := "fw-gocloud-doc-" + runID()
	if _, err := ddbV2.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(docTbl),
		AttributeDefinitions: []ddbtypes.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		},
		KeySchema: []ddbtypes.KeySchemaElement{
			{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash},
		},
		BillingMode: ddbtypes.BillingModePayPerRequest,
	}); err != nil {
		t.Fatalf("CreateTable docstore: %v", err)
	}

	sess, err := awssessv1.NewSession(&awsv1.Config{
		Region:      awsv1.String("us-east-1"),
		Endpoint:    awsv1.String(os.Getenv("FRAMEWORKS_DDB_ENDPOINT")),
		Credentials: awscredsv1.NewStaticCredentials("test", "test", ""),
	})
	if err != nil {
		t.Fatalf("v1 NewSession: %v", err)
	}
	coll, err := awsdynamodb.OpenCollection(ddbv1.New(sess), docTbl, "id", "", nil)
	if err != nil {
		t.Fatalf("awsdynamodb.OpenCollection: %v", err)
	}
	defer coll.Close()

	type dsItem struct {
		ID   string `docstore:"id"`
		Name string `docstore:"name"`
	}
	if err := coll.Put(ctx, &dsItem{ID: "d-1", Name: "gocloud-doc"}); err != nil {
		t.Fatalf("docstore Put: %v", err)
	}
	var gotDS dsItem
	gotDS.ID = "d-1"
	if err := coll.Get(ctx, &gotDS); err != nil {
		t.Fatalf("docstore Get: %v", err)
	}
	if gotDS.Name != "gocloud-doc" {
		t.Fatalf("docstore Get Name = %q", gotDS.Name)
	}
}

func TestStrictSemanticGuardsDDBTransactLimitAndGSIConsistentRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	capRT := &headerCaptureTransport{base: http.DefaultTransport}
	cfg := loadAWSConfig(t, &http.Client{Transport: capRT})
	ddb := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(os.Getenv("FRAMEWORKS_DDB_ENDPOINT"))
	})

	tbl := "fw-go-guard-" + runID()
	if _, err := ddb.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(tbl),
		AttributeDefinitions: []ddbtypes.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("gpk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		},
		KeySchema: []ddbtypes.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash},
		},
		GlobalSecondaryIndexes: []ddbtypes.GlobalSecondaryIndex{
			{
				IndexName: aws.String("g1"),
				KeySchema: []ddbtypes.KeySchemaElement{
					{AttributeName: aws.String("gpk"), KeyType: ddbtypes.KeyTypeHash},
				},
				Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
			},
		},
		BillingMode: ddbtypes.BillingModePayPerRequest,
	}); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}

	// 1. ddb.gsi_consistent_read
	_, err := ddb.Query(ctx, &dynamodb.QueryInput{
		TableName:              aws.String(tbl),
		IndexName:              aws.String("g1"),
		ConsistentRead:         aws.Bool(true),
		KeyConditionExpression: aws.String("gpk = :v"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
			":v": &ddbtypes.AttributeValueMemberS{Value: "x"},
		},
	})
	if err == nil {
		t.Fatal("expected error for GSI ConsistentRead=true")
	}
	status, hdrs := capRT.last()
	if status != http.StatusBadRequest || hdrs.Get("X-Bridge-Error-Origin") != "bridge-semantic-strict" {
		t.Fatalf("GSI ConsistentRead got status=%d origin=%q, want (400, bridge-semantic-strict)", status, hdrs.Get("X-Bridge-Error-Origin"))
	}

	// 2. ddb.transact_limit_exceeded (>100 items)
	txItems := make([]ddbtypes.TransactWriteItem, 101)
	for i := 0; i < 101; i++ {
		txItems[i] = ddbtypes.TransactWriteItem{
			Put: &ddbtypes.Put{
				TableName: aws.String(tbl),
				Item: map[string]ddbtypes.AttributeValue{
					"pk": &ddbtypes.AttributeValueMemberS{Value: fmt.Sprintf("tx-%d", i)},
				},
			},
		}
	}
	_, err = ddb.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: txItems,
	})
	if err == nil {
		t.Fatal("expected error for >100 TransactWriteItems")
	}
	status, hdrs = capRT.last()
	if status != http.StatusBadRequest || hdrs.Get("X-Bridge-Error-Origin") != "bridge-semantic-strict" {
		t.Fatalf("TransactWriteItems >100 got status=%d origin=%q, want (400, bridge-semantic-strict)", status, hdrs.Get("X-Bridge-Error-Origin"))
	}
}
