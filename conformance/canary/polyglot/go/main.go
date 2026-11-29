package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime/debug"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

type nonSeekableReader struct {
	r io.Reader
}

func (n nonSeekableReader) Read(p []byte) (int, error) {
	return n.r.Read(p)
}

func fail(err error) {
	b, _ := json.Marshal(map[string]any{
		"language": "go",
		"status":   "fail",
		"error":    err.Error(),
	})
	fmt.Fprintln(os.Stderr, string(b))
	os.Exit(1)
}

func assert(cond bool, msg string) {
	if !cond {
		fail(errors.New(msg))
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	runID := os.Getenv("CANARY_RUN_ID")
	region := os.Getenv("AWS_REGION")
	if region == "" {
		region = "us-east-1"
	}
	ops := map[string]bool{}

	cfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion(region),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
	)
	if err != nil {
		fail(err)
	}

	// 1-3. DynamoDB
	ddbEp := os.Getenv("CANARY_DDB_ENDPOINT")
	ddb := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(ddbEp)
	})
	tblName := "canary-tbl-" + runID
	if _, err := ddb.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String(tblName),
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash}},
		BillingMode:          ddbtypes.BillingModePayPerRequest,
	}); err != nil {
		fail(err)
	}
	if _, err := ddb.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(tblName),
		Item: map[string]ddbtypes.AttributeValue{
			"pk":      &ddbtypes.AttributeValueMemberS{Value: "item-" + runID},
			"payload": &ddbtypes.AttributeValueMemberS{Value: "hello-ddb"},
		},
	}); err != nil {
		fail(err)
	}
	ops["ddb_put_item"] = true

	gotItem, err := ddb.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(tblName),
		Key: map[string]ddbtypes.AttributeValue{
			"pk": &ddbtypes.AttributeValueMemberS{Value: "item-" + runID},
		},
	})
	if err != nil {
		fail(err)
	}
	payloadAV, ok := gotItem.Item["payload"].(*ddbtypes.AttributeValueMemberS)
	assert(ok && payloadAV.Value == "hello-ddb", "ddb GetItem payload mismatch")
	ops["ddb_get_item"] = true

	_, err = ddb.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           aws.String(tblName),
		ConditionExpression: aws.String("attribute_not_exists(pk)"),
		Item: map[string]ddbtypes.AttributeValue{
			"pk":      &ddbtypes.AttributeValueMemberS{Value: "item-" + runID},
			"payload": &ddbtypes.AttributeValueMemberS{Value: "dup"},
		},
	})
	var ccf *ddbtypes.ConditionalCheckFailedException
	assert(errors.As(err, &ccf), fmt.Sprintf("expected ConditionalCheckFailedException, got %v", err))
	ops["ddb_conditional_fail"] = true

	// 4-5. SQS
	sqsEp := os.Getenv("CANARY_SQS_ENDPOINT")
	sqsClient := sqs.NewFromConfig(cfg, func(o *sqs.Options) {
		o.BaseEndpoint = aws.String(sqsEp)
	})
	cqOut, err := sqsClient.CreateQueue(ctx, &sqs.CreateQueueInput{
		QueueName: aws.String("canary-q-" + runID),
	})
	if err != nil {
		fail(err)
	}
	qURL := aws.ToString(cqOut.QueueUrl)
	sendOut, err := sqsClient.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:    aws.String(qURL),
		MessageBody: aws.String("sqs-" + runID),
	})
	if err != nil {
		fail(err)
	}
	assert(aws.ToString(sendOut.MessageId) != "", "sqs SendMessage missing MessageId")
	ops["sqs_send"] = true

	recvOut, err := sqsClient.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(qURL),
		MaxNumberOfMessages: 1,
		WaitTimeSeconds:     1,
	})
	if err != nil {
		fail(err)
	}
	assert(len(recvOut.Messages) == 1 && aws.ToString(recvOut.Messages[0].Body) == "sqs-"+runID, "sqs ReceiveMessage mismatch")
	if _, err := sqsClient.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(qURL),
		ReceiptHandle: recvOut.Messages[0].ReceiptHandle,
	}); err != nil {
		fail(err)
	}
	ops["sqs_receive_delete"] = true

	// 6. S3 buffered + streaming/checksum + GetObject
	s3Ep := os.Getenv("CANARY_S3_ENDPOINT")
	s3Client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(s3Ep)
		o.UsePathStyle = true
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenSupported
	})
	bucket := "canary-bkt-" + runID
	if _, err := s3Client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		fail(err)
	}
	putBuf, err := s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String("buffered.txt"),
		Body:   bytes.NewReader([]byte("buffered-payload")),
	})
	if err != nil {
		fail(err)
	}
	assert(aws.ToString(putBuf.ETag) != "", "s3 buffered PutObject missing ETag")

	streamPayload := bytes.Repeat([]byte("streaming-checksum-payload-"), 64)
	putStream, err := s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:            aws.String(bucket),
		Key:               aws.String("streaming.txt"),
		Body:              bytes.NewReader(streamPayload),
		ContentLength:     aws.Int64(int64(len(streamPayload))),
		ChecksumAlgorithm: s3types.ChecksumAlgorithmCrc32,
	}, s3.WithAPIOptions(v4.SwapComputePayloadSHA256ForUnsignedPayloadMiddleware))
	if err != nil {
		fail(err)
	}
	assert(aws.ToString(putStream.ETag) != "", "s3 streaming PutObject missing ETag")

	gotObj, err := s3Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String("streaming.txt"),
	})
	if err != nil {
		fail(err)
	}
	gotBytes, err := io.ReadAll(gotObj.Body)
	_ = gotObj.Body.Close()
	if err != nil {
		fail(err)
	}
	assert(bytes.Equal(gotBytes, streamPayload), "s3 GetObject payload mismatch")
	ops["s3_put_get"] = true

	// 7. Secrets Manager
	secEp := os.Getenv("CANARY_SECRETS_ENDPOINT")
	smClient := secretsmanager.NewFromConfig(cfg, func(o *secretsmanager.Options) {
		o.BaseEndpoint = aws.String(secEp)
	})
	secName := "canary-sec-" + runID
	if _, err := smClient.CreateSecret(ctx, &secretsmanager.CreateSecretInput{
		Name:         aws.String(secName),
		SecretString: aws.String("super-secret-" + runID),
	}); err != nil {
		fail(err)
	}
	secVal, err := smClient.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{
		SecretId: aws.String(secName),
	})
	if err != nil {
		fail(err)
	}
	assert(aws.ToString(secVal.SecretString) == "super-secret-"+runID, "secretsmanager mismatch")
	ops["secrets_create_get"] = true

	// 8. KMS
	kmsClient := kms.NewFromConfig(cfg, func(o *kms.Options) {
		o.BaseEndpoint = aws.String(secEp)
	})
	ckOut, err := kmsClient.CreateKey(ctx, &kms.CreateKeyInput{Description: aws.String("canary-key")})
	if err != nil {
		fail(err)
	}
	keyID := aws.ToString(ckOut.KeyMetadata.KeyId)
	pt := []byte("kms-plaintext-" + runID)
	encOut, err := kmsClient.Encrypt(ctx, &kms.EncryptInput{
		KeyId:     aws.String(keyID),
		Plaintext: pt,
	})
	if err != nil {
		fail(err)
	}
	decOut, err := kmsClient.Decrypt(ctx, &kms.DecryptInput{
		KeyId:          aws.String(keyID),
		CiphertextBlob: encOut.CiphertextBlob,
	})
	if err != nil {
		fail(err)
	}
	assert(bytes.Equal(decOut.Plaintext, pt), "kms decrypt mismatch")
	ops["kms_encrypt_decrypt"] = true

	// 9. Azure Cosmos DB (Gateway)
	cosmosCred, err := azcosmos.NewKeyCredential(os.Getenv("CANARY_COSMOS_KEY"))
	if err != nil {
		fail(err)
	}
	cosmosClient, err := azcosmos.NewClientWithKey(os.Getenv("CANARY_COSMOS_ENDPOINT"), cosmosCred, nil)
	if err != nil {
		fail(err)
	}
	dbID := "canary_db_" + runID
	if _, err := cosmosClient.CreateDatabase(ctx, azcosmos.DatabaseProperties{ID: dbID}, nil); err != nil {
		var respErr *azcore.ResponseError
		if !errors.As(err, &respErr) || respErr.StatusCode != http.StatusConflict {
			fail(err)
		}
	}
	dbClient, err := cosmosClient.NewDatabase(dbID)
	if err != nil {
		fail(err)
	}
	if _, err := dbClient.CreateContainer(ctx, azcosmos.ContainerProperties{
		ID: "items",
		PartitionKeyDefinition: azcosmos.PartitionKeyDefinition{
			Paths: []string{"/pk"},
		},
	}, nil); err != nil {
		var respErr *azcore.ResponseError
		if !errors.As(err, &respErr) || respErr.StatusCode != http.StatusConflict {
			fail(err)
		}
	}
	contClient, err := dbClient.NewContainer("items")
	if err != nil {
		fail(err)
	}
	docBytes, _ := json.Marshal(map[string]any{
		"id":  "doc-" + runID,
		"pk":  "tenant-1",
		"val": 123,
	})
	if _, err := contClient.UpsertItem(ctx, azcosmos.NewPartitionKeyString("tenant-1"), docBytes, nil); err != nil {
		fail(err)
	}
	pager := contClient.NewQueryItemsPager(
		"SELECT * FROM c WHERE c.pk = @pk",
		azcosmos.NewPartitionKeyString("tenant-1"),
		&azcosmos.QueryOptions{
			QueryParameters: []azcosmos.QueryParameter{{Name: "@pk", Value: "tenant-1"}},
		},
	)
	foundDoc := false
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			fail(err)
		}
		for _, raw := range page.Items {
			if strings.Contains(string(raw), "doc-"+runID) {
				foundDoc = true
			}
		}
	}
	assert(foundDoc, "cosmos query did not return upserted item")
	ops["cosmos_crud_query"] = true

	// 10. Azure Service Bus (AMQP)
	sbClient, err := azservicebus.NewClientFromConnectionString(os.Getenv("CANARY_SB_CONNECTION_STRING"), nil)
	if err != nil {
		fail(err)
	}
	defer sbClient.Close(context.Background())

	sbQueue := os.Getenv("CANARY_SB_QUEUE")
	sender, err := sbClient.NewSender(sbQueue, nil)
	if err != nil {
		fail(err)
	}
	if err := sender.SendMessage(ctx, &azservicebus.Message{Body: []byte("sb-msg-" + runID)}, nil); err != nil {
		fail(err)
	}
	_ = sender.Close(ctx)

	receiver, err := sbClient.NewReceiverForQueue(sbQueue, nil)
	if err != nil {
		fail(err)
	}
	recvCtx, recvCancel := context.WithTimeout(ctx, 8*time.Second)
	sbMsgs, err := receiver.ReceiveMessages(recvCtx, 1, nil)
	recvCancel()
	if err != nil {
		fail(err)
	}
	assert(len(sbMsgs) == 1 && strings.Contains(string(sbMsgs[0].Body), "sb-msg-"+runID), "servicebus message mismatch")
	if err := receiver.CompleteMessage(ctx, sbMsgs[0], nil); err != nil {
		fail(err)
	}
	_ = receiver.Close(ctx)
	ops["servicebus_amqp"] = true

	// 11. Azure Blob
	blobClient, err := azblob.NewClientFromConnectionString(os.Getenv("CANARY_BLOB_CONNECTION_STRING"), nil)
	if err != nil {
		fail(err)
	}
	blobCont := strings.ToLower("canary-blob-" + runID)
	if _, err := blobClient.CreateContainer(ctx, blobCont, nil); err != nil {
		fail(err)
	}
	if _, err := blobClient.UploadBuffer(ctx, blobCont, "hello.txt", []byte("hello-azblob"), nil); err != nil {
		fail(err)
	}
	dlResp, err := blobClient.DownloadStream(ctx, blobCont, "hello.txt", nil)
	if err != nil {
		fail(err)
	}
	dlBytes, err := io.ReadAll(dlResp.Body)
	_ = dlResp.Body.Close()
	if err != nil {
		fail(err)
	}
	assert(string(dlBytes) == "hello-azblob", "azblob download mismatch")
	ops["blob_upload_download"] = true

	// 12. Azure Error Round-Trip (404)
	_, err = blobClient.DownloadStream(ctx, blobCont, "does-not-exist.txt", nil)
	var azErr *azcore.ResponseError
	assert(errors.As(err, &azErr) && azErr.StatusCode == http.StatusNotFound, fmt.Sprintf("expected 404 azcore.ResponseError, got %v", err))
	ops["azure_error_roundtrip"] = true

	sdkVersions := map[string]string{}
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range bi.Deps {
			if strings.HasPrefix(dep.Path, "github.com/aws/aws-sdk-go-v2/service/") ||
				strings.HasPrefix(dep.Path, "github.com/Azure/azure-sdk-for-go/sdk/") {
				sdkVersions[dep.Path] = dep.Version
			}
		}
	}

	out, _ := json.Marshal(map[string]any{
		"language":    "go",
		"status":      "pass",
		"operations":  ops,
		"sdkVersions": sdkVersions,
	})
	fmt.Println(string(out))
}
