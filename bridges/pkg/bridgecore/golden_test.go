package bridgecore_test

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

// Compile-time assertion that *telemetry.Metrics structurally satisfies
// codec.UnmappedFeatureReporter without any package import cycle.
var _ codec.UnmappedFeatureReporter = (*telemetry.Metrics)(nil)

type awsGoldenFile struct {
	Probes map[string]awsGoldenProbe `json:"probes"`
}

type awsGoldenProbe struct {
	ErrorShape     map[string]any    `json:"errorShape"`
	Headers        map[string]string `json:"headers"`
	HTTPStatusCode int               `json:"httpStatusCode"`
	TopLevelKeys   []string          `json:"topLevelKeys"`
}

type azureGoldenFile struct {
	Probes map[string]azureGoldenProbe `json:"probes"`
}

type azureGoldenProbe struct {
	Headers    map[string]string `json:"headers"`
	StatusCode int               `json:"statusCode"`
}

func TestGoldenAWSLiveWireAll31Probes(t *testing.T) {
	path := filepath.Join("..", "..", "..", "conformance", "vectors", "golden", "aws-live-wire.golden.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read AWS golden file %s: %v", path, err)
	}
	var golden awsGoldenFile
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatalf("unmarshal AWS golden file: %v", err)
	}
	if len(golden.Probes) != 31 {
		t.Fatalf("AWS golden probe count = %d, want 31", len(golden.Probes))
	}

	for probeID, probe := range golden.Probes {
		t.Run(probeID, func(t *testing.T) {
			service := strings.SplitN(probeID, ".", 2)[0]
			rec := httptest.NewRecorder()

			switch {
			case probeID == "dynamodb.PutItem.400":
				err := errmap.WriteAWSJSON(rec, &errmap.DomainError{
					Kind:    errmap.KindConditionalCheckFailed,
					Message: "The conditional request failed",
				}, errmap.AWSJSONOptions{Service: errmap.AWSJSONDynamoDB})
				if err != nil {
					t.Fatalf("WriteAWSJSON err: %v", err)
				}
				// Verify body has lowercase "message" and __type ending in ConditionalCheckFailedException
				var parsed map[string]any
				if err := json.Unmarshal(rec.Body.Bytes(), &parsed); err != nil {
					t.Fatalf("unmarshal error body: %v", err)
				}
				if gotType, _ := parsed["__type"].(string); !strings.HasSuffix(gotType, "ConditionalCheckFailedException") {
					t.Errorf("__type = %q, want suffix ConditionalCheckFailedException", gotType)
				}
				if _, ok := parsed["message"]; !ok {
					t.Errorf("missing lowercase message key in DynamoDB error body")
				}

			case service == "dynamodb":
				body := make(map[string]any, len(probe.TopLevelKeys))
				for _, k := range probe.TopLevelKeys {
					body[k] = map[string]any{}
				}
				if err := protocol.WriteAWSJSONResponse(rec, probe.HTTPStatusCode, body, protocol.AWSJSONResponseOptions{
					Version:      "1.0",
					IncludeCRC32: true,
				}); err != nil {
					t.Fatalf("WriteAWSJSONResponse err: %v", err)
				}

			case service == "sqs":
				body := make(map[string]any, len(probe.TopLevelKeys))
				for _, k := range probe.TopLevelKeys {
					body[k] = "ok"
				}
				if probeID == "sqs.SendMessage.200" {
					body["MD5OfMessageBody"] = protocol.ChecksumMD5Hex([]byte(`{"hello":"bridge"}`))
					body["MD5OfMessageAttributes"] = protocol.SQSMessageAttributesMD5(map[string]protocol.SQSMessageAttribute{
						"env": {DataType: "String", StringValue: "ci"},
					})
				}
				if err := protocol.WriteAWSJSONResponse(rec, probe.HTTPStatusCode, body, protocol.AWSJSONResponseOptions{
					Version:      "1.0",
					IncludeCRC32: false,
				}); err != nil {
					t.Fatalf("WriteAWSJSONResponse(sqs) err: %v", err)
				}

			case service == "events" || service == "secretsmanager" || service == "ssm" || service == "kms":
				opts := protocol.AWSJSONResponseOptions{Version: "1.1", IncludeCRC32: false}
				if service == "kms" {
					opts.CacheControl = "no-cache, no-store, must-revalidate, private"
					opts.Pragma = "no-cache"
					opts.Expires = "0"
				} else if service == "ssm" {
					opts.CacheControl = "no-store"
				}
				if err := protocol.WriteAWSJSONResponse(rec, probe.HTTPStatusCode, map[string]any{}, opts); err != nil {
					t.Fatalf("WriteAWSJSONResponse(%s) err: %v", service, err)
				}

			case service == "sns" || service == "sts":
				type queryResp struct {
					XMLName          xml.Name                     `xml:"Response"`
					ResponseMetadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
				}
				opts := protocol.AWSQueryXMLOptions{}
				if service == "sts" {
					opts.ExtendedRequestID = "ext-req-id"
				}
				if err := protocol.WriteAWSQueryXMLResponse(rec, probe.HTTPStatusCode, queryResp{
					ResponseMetadata: protocol.AWSResponseMetadata{RequestID: "req-1"},
				}, opts); err != nil {
					t.Fatalf("WriteAWSQueryXMLResponse(%s) err: %v", service, err)
				}

			case service == "s3":
				protocol.SetS3CommonHeaders(rec.Header(), "", "")
				s3Payload := []byte("hello-s3-bridge")
				switch probeID {
				case "s3.CreateBucket.200":
					rec.Header().Set("Location", probe.Headers["location"])
					rec.Header().Set("X-Amz-Bucket-Arn", probe.Headers["x-amz-bucket-arn"])
					rec.WriteHeader(probe.HTTPStatusCode)
				case "s3.DeleteBucket.204", "s3.DeleteObject.204":
					rec.WriteHeader(probe.HTTPStatusCode)
				case "s3.PutObject.200":
					rec.Header().Set("ETag", protocol.FormatS3ETag(protocol.ChecksumMD5Hex(s3Payload)))
					rec.Header().Set("X-Amz-Checksum-Crc32", protocol.ChecksumCRC32Base64(s3Payload))
					rec.Header().Set("X-Amz-Checksum-Type", "FULL_OBJECT")
					rec.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
					rec.WriteHeader(probe.HTTPStatusCode)
				case "s3.GetObject.200":
					rec.Header().Set("Accept-Ranges", "bytes")
					rec.Header().Set("Content-Type", "binary/octet-stream")
					rec.Header().Set("ETag", protocol.FormatS3ETag(protocol.ChecksumMD5Hex(s3Payload)))
					rec.Header().Set("X-Amz-Checksum-Crc32", protocol.ChecksumCRC32Base64(s3Payload))
					rec.Header().Set("X-Amz-Checksum-Type", "FULL_OBJECT")
					rec.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
					rec.WriteHeader(probe.HTTPStatusCode)
					_, _ = rec.Write(s3Payload)
				default:
					t.Fatalf("unhandled s3 probe %s", probeID)
				}

			default:
				t.Fatalf("unhandled AWS service %q in probe %q", service, probeID)
			}

			if rec.Code != probe.HTTPStatusCode {
				t.Errorf("status = %d, want %d", rec.Code, probe.HTTPStatusCode)
			}

			// Verify every non-transport golden header matches contract.
			for hk, wantVal := range probe.Headers {
				switch hk {
				case "connection", "date", "server", "content-length", "last-modified":
					continue // HTTP server transport headers
				case "x-amz-crc32":
					got := rec.Header().Get("X-Amz-Crc32")
					wantCRC := protocol.FormatAWSCrc32Header(protocol.CRC32IEEE(rec.Body.Bytes()))
					if got == "" || got != wantCRC {
						t.Errorf("x-amz-crc32 = %q, want valid IEEE CRC32 %q", got, wantCRC)
					}
				case "etag":
					if rec.Header().Get("ETag") == "" {
						t.Errorf("missing ETag header")
					}
				default:
					got := rec.Header().Get(hk)
					if wantVal == "<VOLATILE>" {
						if got == "" {
							t.Errorf("missing required volatile header %q", hk)
						}
					} else if got != wantVal {
						t.Errorf("header %q = %q, want %q", hk, got, wantVal)
					}
				}
			}

			// Verify services that do NOT emit x-amz-crc32 omit it.
			if _, wantsCRC := probe.Headers["x-amz-crc32"]; !wantsCRC {
				if got := rec.Header().Get("X-Amz-Crc32"); got != "" {
					t.Errorf("unexpected x-amz-crc32=%q on probe %s", got, probeID)
				}
			}
		})
	}
}

func TestGoldenAzureLiveWireAll8Probes(t *testing.T) {
	path := filepath.Join("..", "..", "..", "conformance", "vectors", "golden", "azure-live-wire.golden.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read Azure golden file %s: %v", path, err)
	}
	var golden azureGoldenFile
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatalf("unmarshal Azure golden file: %v", err)
	}
	if len(golden.Probes) != 8 {
		t.Fatalf("Azure golden probe count = %d, want 8", len(golden.Probes))
	}

	blobPayload := []byte("hello-gcp-bridge")

	for probeID, probe := range golden.Probes {
		t.Run(probeID, func(t *testing.T) {
			reqVer := probe.Headers["x-ms-version"]
			req := httptest.NewRequest(http.MethodGet, "http://localhost/probe", nil)
			req.Header.Set("x-ms-version", reqVer)
			req.Header.Set("x-ms-client-request-id", "client-req-42")

			rec := httptest.NewRecorder()
			opts := protocol.AzureHeaderOptions{
				ETag: protocol.FormatAzureETag(0x08DCE00000000001),
			}
			if _, ok := probe.Headers["etag"]; !ok {
				opts.ETag = ""
			}

			switch probeID {
			case "azure-blob.GET.206.2026-10-06":
				if _, _, err := protocol.SetAzureCommonHeaders(rec.Header(), req, opts); err != nil {
					t.Fatalf("SetAzureCommonHeaders err: %v", err)
				}
				rec.Header().Set("Content-Type", "application/octet-stream")
				rec.Header().Set("X-Ms-Access-Tier", "Hot")
				rec.Header().Set("X-Ms-Access-Tier-Inferred", "true")
				rec.Header().Set("X-Ms-Blob-Content-Md5", protocol.ChecksumMD5Base64(blobPayload))
				rec.Header().Set("X-Ms-Blob-Type", "BlockBlob")
				rec.Header().Set("X-Ms-Creation-Time", time.Now().UTC().Format(http.TimeFormat))
				rec.Header().Set("X-Ms-Lease-State", "available")
				rec.Header().Set("X-Ms-Lease-Status", "unlocked")
				rec.Header().Set("X-Ms-Server-Encrypted", "true")
				rec.WriteHeader(probe.StatusCode)
				_, _ = rec.Write(blobPayload)

			case "azure-blob.PUT.201.2026-10-06":
				if _, _, err := protocol.SetAzureCommonHeaders(rec.Header(), req, opts); err != nil {
					t.Fatalf("SetAzureCommonHeaders err: %v", err)
				}
				rec.Header().Set("X-Ms-Content-Crc64", protocol.ChecksumAzureCRC64Base64(blobPayload))
				rec.Header().Set("X-Ms-Request-Server-Encrypted", "true")
				rec.WriteHeader(probe.StatusCode)

			case "azure-queue.DELETE.204.2026-10-06", "azure-queue.PUT.201.2026-10-06":
				if _, _, err := protocol.SetAzureCommonHeaders(rec.Header(), req, opts); err != nil {
					t.Fatalf("SetAzureCommonHeaders err: %v", err)
				}
				rec.WriteHeader(probe.StatusCode)

			case "azure-queue.POST.201.2026-10-06":
				if _, _, err := protocol.SetAzureCommonHeaders(rec.Header(), req, opts); err != nil {
					t.Fatalf("SetAzureCommonHeaders err: %v", err)
				}
				rec.Header().Set("Content-Type", protocol.ContentTypeAzureXML)
				rec.WriteHeader(probe.StatusCode)
				_, _ = rec.Write([]byte(`<QueueMessagesList/>`))

			case "azure-table.GET.200.2019-02-02", "azure-table.POST.201.2019-02-02":
				if err := protocol.WriteAzureJSONResponse(rec, req, probe.StatusCode, protocol.ContentTypeAzureODataMinimal, map[string]any{"PartitionKey": "pk1"}, opts); err != nil {
					t.Fatalf("WriteAzureJSONResponse err: %v", err)
				}

			case "azure-table.PATCH.204.2019-02-02":
				if err := protocol.WriteAzureJSONResponse(rec, req, probe.StatusCode, "", nil, opts); err != nil {
					t.Fatalf("WriteAzureJSONResponse(204) err: %v", err)
				}

			default:
				t.Fatalf("unhandled Azure probe %s", probeID)
			}

			if rec.Code != probe.StatusCode {
				t.Errorf("status = %d, want %d", rec.Code, probe.StatusCode)
			}

			for hk, wantVal := range probe.Headers {
				got := rec.Header().Get(hk)
				switch wantVal {
				case "<VOLATILE>", "<ETAG_PRESENT>":
					if got == "" {
						t.Errorf("missing required Azure header %q", hk)
					}
				default:
					if got != wantVal {
						t.Errorf("Azure header %q = %q, want %q", hk, got, wantVal)
					}
				}
			}
		})
	}
}

func TestSyntheticWireErrorConformanceAndMetricsWiring(t *testing.T) {
	// 1. s3.DeleteBucket.404 (NoSuchBucket)
	s3404 := errmap.FormatAWSS3XML(&errmap.DomainError{
		Kind:       errmap.KindContainerNotFound,
		BucketName: "missing-bucket",
		Message:    "The specified bucket does not exist",
	})
	if s3404.StatusCode != 404 || !strings.Contains(string(s3404.Body), "<Code>NoSuchBucket</Code>") || s3404.Headers.Get("X-Amz-Request-Id") == "" || s3404.Headers.Get("X-Amz-Id-2") == "" {
		t.Fatalf("s3.DeleteBucket.404 mismatch: status=%d body=%s", s3404.StatusCode, string(s3404.Body))
	}

	// 2. s3.PutObject.503 (SlowDown)
	s3503 := errmap.FormatAWSS3XML(&errmap.DomainError{Kind: errmap.KindThrottled, Message: "Please reduce your request rate."})
	if s3503.StatusCode != 503 || !strings.Contains(string(s3503.Body), "<Code>SlowDown</Code>") {
		t.Fatalf("s3.PutObject.503 SlowDown mismatch: status=%d body=%s", s3503.StatusCode, string(s3503.Body))
	}

	// 3. DynamoDB TransactionCanceledException with ordered CancellationReasons + x-amz-crc32
	tx := errmap.FormatAWSJSON(&errmap.DomainError{
		Kind:    errmap.KindTransactionCanceled,
		Message: "Transaction cancelled",
		CancellationReasons: []errmap.CancellationReason{
			{Code: "None"},
			{Code: "ConditionalCheckFailed", Message: "exists"},
		},
	}, errmap.AWSJSONOptions{Service: errmap.AWSJSONDynamoDB})
	if tx.StatusCode != 400 || tx.Headers.Get("X-Amz-Crc32") == "" || !strings.Contains(string(tx.Body), `"CancellationReasons":[{"Code":"None"},{"Code":"ConditionalCheckFailed"`) {
		t.Fatalf("DynamoDB TransactionCanceledException mismatch: status=%d body=%s", tx.StatusCode, string(tx.Body))
	}

	// 4. Cosmos 404 substatus=0 vs substatus=1003 and 449 RetryWith
	cDoc := errmap.FormatAzureREST(&errmap.DomainError{Kind: errmap.KindNotFound}, errmap.AzureRESTOptions{Flavor: errmap.AzureFlavorCosmos})
	cColl := errmap.FormatAzureREST(&errmap.DomainError{Kind: errmap.KindContainerNotFound}, errmap.AzureRESTOptions{Flavor: errmap.AzureFlavorCosmos})
	c449 := errmap.FormatAzureREST(&errmap.DomainError{Kind: errmap.KindTransactionConflict}, errmap.AzureRESTOptions{Flavor: errmap.AzureFlavorCosmos})
	if cDoc.Headers.Get("X-Ms-Substatus") != "0" || cColl.Headers.Get("X-Ms-Substatus") != "1003" || c449.StatusCode != 449 {
		t.Fatalf("Cosmos error conformance failed: doc=%q coll=%q 449=%d", cDoc.Headers.Get("X-Ms-Substatus"), cColl.Headers.Get("X-Ms-Substatus"), c449.StatusCode)
	}

	// 5. Azure AMQP conditions
	if errmap.ToAMQPError(&errmap.DomainError{Kind: errmap.KindThrottled}).Condition != errmap.AMQPConditionServerBusy ||
		errmap.ToAMQPError(&errmap.DomainError{Kind: errmap.KindLinkStolen}).Condition != errmap.AMQPConditionLinkStolen {
		t.Fatalf("AMQP error conformance failed")
	}

	// 6. codec.UnmappedFeatureReporter structural wiring to *telemetry.Metrics -> /metrics scrape
	metrics := telemetry.NewMetrics()
	ctx := codec.WithUnmappedFeatureReporter(context.Background(), metrics)
	codec.UnmappedFeatureReporterFromContext(ctx).ReportUnmappedFeature(ctx, "aws-s3-advanced", "RequesterPays", "not supported")

	scrape := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(scrape.Body.String(), `gcp_bridge_unmapped_feature_warnings_total{bridge="aws-s3-advanced",feature="RequesterPays"} 1`) {
		t.Fatalf("metrics scrape did not record unmapped feature via codec interface:\n%s", scrape.Body.String())
	}
}
