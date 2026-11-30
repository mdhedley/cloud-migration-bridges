package eventsconformance

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-lambda-go/events"
)

type fixtureDoc struct {
	SchemaVersion         string        `json:"schemaVersion"`
	UpstreamCases         []fixtureCase `json:"upstreamCases"`
	BatchItemFailureCases []fixtureCase `json:"batchItemFailureCases"`
}

type fixtureCase struct {
	ID        string          `json:"id"`
	EventType string          `json:"eventType"`
	Payload   json.RawMessage `json:"payload"`
}

type batchInput struct {
	Cases []fixtureCase `json:"cases"`
}

func validateEventCase(t *testing.T, c fixtureCase) {
	t.Helper()
	switch c.EventType {
	case "apigw_v1":
		var ev events.APIGatewayProxyRequest
		if err := json.Unmarshal(c.Payload, &ev); err != nil {
			t.Fatalf("%s: unmarshal APIGatewayProxyRequest: %v", c.ID, err)
		}
		if ev.HTTPMethod == "" || ev.Path == "" {
			t.Fatalf("%s: missing HTTPMethod/Path in APIGatewayProxyRequest: %+v", c.ID, ev)
		}
	case "apigw_v2":
		var ev events.APIGatewayV2HTTPRequest
		if err := json.Unmarshal(c.Payload, &ev); err != nil {
			t.Fatalf("%s: unmarshal APIGatewayV2HTTPRequest: %v", c.ID, err)
		}
		if ev.Version != "2.0" || ev.RequestContext.HTTP.Method == "" {
			t.Fatalf("%s: invalid APIGatewayV2HTTPRequest: version=%q method=%q", c.ID, ev.Version, ev.RequestContext.HTTP.Method)
		}
	case "sqs":
		var ev events.SQSEvent
		if err := json.Unmarshal(c.Payload, &ev); err != nil {
			t.Fatalf("%s: unmarshal SQSEvent: %v", c.ID, err)
		}
		if len(ev.Records) == 0 || ev.Records[0].MessageId == "" {
			t.Fatalf("%s: expected non-empty SQSEvent records with messageId", c.ID)
		}
	case "sns":
		var ev events.SNSEvent
		if err := json.Unmarshal(c.Payload, &ev); err != nil {
			t.Fatalf("%s: unmarshal SNSEvent: %v", c.ID, err)
		}
		if len(ev.Records) == 0 || ev.Records[0].SNS.MessageID == "" {
			t.Fatalf("%s: expected non-empty SNSEvent records with MessageId", c.ID)
		}
	case "s3":
		var ev events.S3Event
		if err := json.Unmarshal(c.Payload, &ev); err != nil {
			t.Fatalf("%s: unmarshal S3Event: %v", c.ID, err)
		}
		if len(ev.Records) == 0 || ev.Records[0].S3.Bucket.Name == "" || ev.Records[0].S3.Object.Key == "" {
			t.Fatalf("%s: expected non-empty S3Event bucket/key", c.ID)
		}
	case "dynamodb":
		var ev events.DynamoDBEvent
		if err := json.Unmarshal(c.Payload, &ev); err != nil {
			t.Fatalf("%s: unmarshal DynamoDBEvent: %v", c.ID, err)
		}
		if len(ev.Records) == 0 || ev.Records[0].EventSource != "aws:dynamodb" {
			t.Fatalf("%s: expected non-empty DynamoDBEvent records", c.ID)
		}
	case "eventbridge":
		var ev events.CloudWatchEvent
		if err := json.Unmarshal(c.Payload, &ev); err != nil {
			t.Fatalf("%s: unmarshal CloudWatchEvent: %v", c.ID, err)
		}
		if ev.DetailType == "" || ev.Source == "" {
			t.Fatalf("%s: missing detail-type/source in CloudWatchEvent", c.ID)
		}
	case "sqs_batch_response":
		var resp events.SQSEventResponse
		if err := json.Unmarshal(c.Payload, &resp); err != nil {
			t.Fatalf("%s: unmarshal SQSEventResponse: %v", c.ID, err)
		}
		var probe struct {
			BatchItemFailures []json.RawMessage `json:"batchItemFailures"`
		}
		if err := json.Unmarshal(c.Payload, &probe); err != nil {
			t.Fatalf("%s: probe batchItemFailures: %v", c.ID, err)
		}
		if len(resp.BatchItemFailures) != len(probe.BatchItemFailures) {
			t.Fatalf("%s: batchItemFailures count=%d, want %d", c.ID, len(resp.BatchItemFailures), len(probe.BatchItemFailures))
		}
	default:
		if strings.HasPrefix(c.EventType, "azure_") {
			return
		}
		t.Fatalf("%s: unsupported eventType %q", c.ID, c.EventType)
	}
}

func TestOfficialLambdaEventTypes(t *testing.T) {
	if batchFile := strings.TrimSpace(os.Getenv("ASL_EVENTS_BATCH_FILE")); batchFile != "" {
		raw, err := os.ReadFile(batchFile)
		if err != nil {
			t.Fatalf("read ASL_EVENTS_BATCH_FILE %q: %v", batchFile, err)
		}
		var batch batchInput
		if err := json.Unmarshal(raw, &batch); err != nil {
			t.Fatalf("parse ASL_EVENTS_BATCH_FILE: %v", err)
		}
		if len(batch.Cases) == 0 {
			t.Fatal("ASL_EVENTS_BATCH_FILE contains zero cases")
		}
		for _, c := range batch.Cases {
			t.Run(c.ID, func(t *testing.T) {
				validateEventCase(t, c)
			})
		}
		return
	}

	if evType := strings.TrimSpace(os.Getenv("ASL_EVENT_TYPE")); evType != "" {
		evFile := strings.TrimSpace(os.Getenv("ASL_EVENT_FILE"))
		var raw []byte
		var err error
		if evFile == "" || evFile == "-" {
			raw, err = io.ReadAll(os.Stdin)
		} else {
			raw, err = os.ReadFile(evFile)
		}
		if err != nil {
			t.Fatalf("read single event: %v", err)
		}
		validateEventCase(t, fixtureCase{ID: fmt.Sprintf("single-%s", evType), EventType: evType, Payload: raw})
		return
	}

	files, err := filepath.Glob(filepath.Join("..", "events", "*.json"))
	if err != nil {
		t.Fatalf("glob events/*.json: %v", err)
	}
	if len(files) < 8 {
		t.Fatalf("expected at least 8 event fixture files, got %d", len(files))
	}

	validated := 0
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("read %s: %v", f, err)
		}
		var doc fixtureDoc
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("parse %s: %v", f, err)
		}
		for _, c := range append(doc.UpstreamCases, doc.BatchItemFailureCases...) {
			if strings.HasPrefix(c.EventType, "azure_") {
				continue
			}
			validated++
			t.Run(filepath.Base(f)+"/"+c.ID, func(t *testing.T) {
				validateEventCase(t, c)
			})
		}
	}
	if validated == 0 {
		t.Fatal("validated zero AWS Lambda event cases")
	}
}
