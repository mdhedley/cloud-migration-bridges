package bridgecore_test

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cache"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/lease"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

type pipelineOIDCFixture struct {
	rsaKey     *rsa.PrivateKey
	kid        string
	issuer     string
	audience   string
	jwksServer *httptest.Server
	stsServer  *httptest.Server
	verifier   *auth.JWKSVerifier
	exchanger  *auth.GCPSTSClient
	sealer     *auth.SoftwareAEADSealer
}

func newPipelineOIDCFixture(t *testing.T) *pipelineOIDCFixture {
	t.Helper()
	rk, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	kid := "pipeline-rsa-k1"
	issuer := "https://idp.bridgecore.test/v2.0"
	audience := "api://gcp-migration-bridge"

	eBytes := big.NewInt(int64(rk.PublicKey.E)).Bytes()
	jwksDoc, _ := json.Marshal(map[string]any{
		"keys": []map[string]any{
			{
				"kty": "RSA",
				"use": "sig",
				"kid": kid,
				"n":   base64.RawURLEncoding.EncodeToString(rk.PublicKey.N.Bytes()),
				"e":   base64.RawURLEncoding.EncodeToString(eBytes),
			},
		},
	})
	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(jwksDoc)
	}))
	t.Cleanup(jwksSrv.Close)

	stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"ya29.federated-alice-gcp","token_type":"Bearer","expires_in":3600}`))
	}))
	t.Cleanup(stsSrv.Close)

	verifier, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		JWKSURI:           jwksSrv.URL,
		AllowedIssuers:    []string{issuer},
		AllowedAudiences:  []string{audience},
		DisableBackground: true,
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	t.Cleanup(func() { _ = verifier.Close() })

	exchanger, err := auth.NewGCPSTSClient(auth.GCPSTSClientConfig{
		Endpoint: stsSrv.URL,
		Audience: "//iam.googleapis.com/locations/global/workforcePools/corp/providers/oidc",
	})
	if err != nil {
		t.Fatalf("NewGCPSTSClient: %v", err)
	}
	t.Cleanup(func() { _ = exchanger.Close() })

	sealer, err := auth.NewSoftwareAEADSealer("sts-k1", nil)
	if err != nil {
		t.Fatalf("NewSoftwareAEADSealer: %v", err)
	}
	t.Cleanup(func() { _ = sealer.Close() })

	return &pipelineOIDCFixture{
		rsaKey:     rk,
		kid:        kid,
		issuer:     issuer,
		audience:   audience,
		jwksServer: jwksSrv,
		stsServer:  stsSrv,
		verifier:   verifier,
		exchanger:  exchanger,
		sealer:     sealer,
	}
}

func (f *pipelineOIDCFixture) signRS256(t *testing.T, subject, oid, tid string, exp time.Time) string {
	t.Helper()
	hdr, _ := json.Marshal(map[string]any{"alg": "RS256", "typ": "JWT", "kid": f.kid})
	pay, _ := json.Marshal(map[string]any{
		"sub":   subject,
		"email": subject,
		"oid":   oid,
		"tid":   tid,
		"iss":   f.issuer,
		"aud":   f.audience,
		"exp":   exp.Unix(),
	})
	input := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(pay)
	sum := sha256.Sum256([]byte(input))
	sig, err := rsa.SignPKCS1v15(rand.Reader, f.rsaKey, crypto.SHA256, sum[:])
	if err != nil {
		t.Fatalf("rsa.SignPKCS1v15: %v", err)
	}
	return input + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestPipelineGoldenAll39LiveWireProbes(t *testing.T) {
	awsRaw, err := os.ReadFile(filepath.Join("..", "..", "..", "conformance", "vectors", "golden", "aws-live-wire.golden.json"))
	if err != nil {
		t.Fatalf("read AWS golden: %v", err)
	}
	var awsGolden awsGoldenFile
	if err := json.Unmarshal(awsRaw, &awsGolden); err != nil {
		t.Fatalf("unmarshal AWS golden: %v", err)
	}
	if len(awsGolden.Probes) != 31 {
		t.Fatalf("AWS golden probes = %d, want 31", len(awsGolden.Probes))
	}

	azRaw, err := os.ReadFile(filepath.Join("..", "..", "..", "conformance", "vectors", "golden", "azure-live-wire.golden.json"))
	if err != nil {
		t.Fatalf("read Azure golden: %v", err)
	}
	var azGolden azureGoldenFile
	if err := json.Unmarshal(azRaw, &azGolden); err != nil {
		t.Fatalf("unmarshal Azure golden: %v", err)
	}
	if len(azGolden.Probes) != 8 {
		t.Fatalf("Azure golden probes = %d, want 8", len(azGolden.Probes))
	}

	fix := newPipelineOIDCFixture(t)
	auditSink := audit.NewMemorySink()
	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileComplianceStrict,
		Sink:    auditSink,
	})
	if err != nil {
		t.Fatalf("NewEmitter: %v", err)
	}

	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:            auth.AuthModeFederatedPrincipal,
		AccountID:       "123456789012",
		WorkforcePoolID: "corp-pool",
		JWKSVerifier:    fix.verifier,
		TokenExchanger:  fix.exchanger,
		Sealer:          fix.sealer,
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	stsBroker, err := auth.NewSTSBroker(auth.STSBrokerConfig{
		Mode:            auth.AuthModeFederatedPrincipal,
		AccountID:       "123456789012",
		WorkforcePoolID: "corp-pool",
		Sealer:          fix.sealer,
		JWKSVerifier:    fix.verifier,
		TokenExchanger:  fix.exchanger,
	})
	if err != nil {
		t.Fatalf("NewSTSBroker: %v", err)
	}

	blobPayload := []byte("hello-gcp-bridge")
	s3Payload := []byte("hello-s3-bridge")

	// Data-plane handler exercised by all 30 non-STS AWS probes and all 8 Azure probes.
	// Note: sts.GetCallerIdentity.200 is served 100% by the built-in STSBroker (never hits this handler!).
	var handlerSawFederatedToken atomic.Int32
	var handlerSawRequestReason atomic.Int32

	pipeline, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "golden-e2e-bridge",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			Audit:      audit.Config{Profile: audit.ProfileComplianceStrict},
		},
		Authenticator:  authenticator,
		STSBroker:      stsBroker,
		AuditEmitter:   emitter,
		GCPBackendName: "mockgcp",
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			// Verify Layer 1 bearer token and Layer 2 X-Goog-Request-Reason reached the handler!
			if tok, ok := gcpclient.BearerTokenFromContext(r.Context()); ok && tok == "ya29.federated-alice-gcp" {
				handlerSawFederatedToken.Add(1)
			}
			if reason, ok := gcpclient.RequestReasonFromContext(r.Context()); ok && strings.Contains(reason, "actor=alice@corp.com") {
				handlerSawRequestReason.Add(1)
			}

			probeID := r.Header.Get("X-Test-Probe-Id")
			if probe, ok := awsGolden.Probes[probeID]; ok {
				svc := strings.SplitN(probeID, ".", 2)[0]
				switch {
				case probeID == "dynamodb.PutItem.400":
					return &errmap.DomainError{
						Kind:    errmap.KindConditionalCheckFailed,
						Message: "The conditional request failed",
					}
				case svc == "dynamodb":
					body := make(map[string]any, len(probe.TopLevelKeys))
					for _, k := range probe.TopLevelKeys {
						body[k] = map[string]any{}
					}
					return protocol.WriteAWSJSONResponse(w, probe.HTTPStatusCode, body, protocol.AWSJSONResponseOptions{
						Version:      "1.0",
						IncludeCRC32: true,
					})
				case svc == "sqs":
					body := make(map[string]any, len(probe.TopLevelKeys))
					for _, k := range probe.TopLevelKeys {
						body[k] = "ok"
					}
					return protocol.WriteAWSJSONResponse(w, probe.HTTPStatusCode, body, protocol.AWSJSONResponseOptions{
						Version:      "1.0",
						IncludeCRC32: false,
					})
				case svc == "events" || svc == "secretsmanager" || svc == "ssm" || svc == "kms":
					opts := protocol.AWSJSONResponseOptions{Version: "1.1", IncludeCRC32: false}
					if svc == "kms" {
						opts.CacheControl = "no-cache, no-store, must-revalidate, private"
						opts.Pragma = "no-cache"
						opts.Expires = "0"
					} else if svc == "ssm" {
						opts.CacheControl = "no-store"
					}
					return protocol.WriteAWSJSONResponse(w, probe.HTTPStatusCode, map[string]any{}, opts)
				case svc == "sns":
					type snsResp struct {
						XMLName          xml.Name                     `xml:"Response"`
						ResponseMetadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
					}
					return protocol.WriteAWSQueryXMLResponse(w, probe.HTTPStatusCode, snsResp{
						ResponseMetadata: protocol.AWSResponseMetadata{RequestID: "sns-req-1"},
					}, protocol.AWSQueryXMLOptions{})
				case svc == "s3":
					protocol.SetS3CommonHeaders(w.Header(), "", "")
					switch probeID {
					case "s3.CreateBucket.200":
						w.Header().Set("Location", probe.Headers["location"])
						w.Header().Set("X-Amz-Bucket-Arn", probe.Headers["x-amz-bucket-arn"])
						w.WriteHeader(probe.HTTPStatusCode)
					case "s3.DeleteBucket.204", "s3.DeleteObject.204":
						w.WriteHeader(probe.HTTPStatusCode)
					case "s3.PutObject.200":
						w.Header().Set("ETag", protocol.FormatS3ETag(protocol.ChecksumMD5Hex(s3Payload)))
						w.Header().Set("X-Amz-Checksum-Crc32", protocol.ChecksumCRC32Base64(s3Payload))
						w.Header().Set("X-Amz-Checksum-Type", "FULL_OBJECT")
						w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
						w.WriteHeader(probe.HTTPStatusCode)
					case "s3.GetObject.200":
						w.Header().Set("Accept-Ranges", "bytes")
						w.Header().Set("Content-Type", "binary/octet-stream")
						w.Header().Set("ETag", protocol.FormatS3ETag(protocol.ChecksumMD5Hex(s3Payload)))
						w.Header().Set("X-Amz-Checksum-Crc32", protocol.ChecksumCRC32Base64(s3Payload))
						w.Header().Set("X-Amz-Checksum-Type", "FULL_OBJECT")
						w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
						w.WriteHeader(probe.HTTPStatusCode)
						_, _ = w.Write(s3Payload)
					}
					return nil
				}
			}

			if probe, ok := azGolden.Probes[probeID]; ok {
				// Verify Layer 3 GCS custom audit headers were populated in Attribution context!
				attr, aok := audit.AttributionFromContext(r.Context())
				if !aok || attr.GCSHeaders[audit.HeaderGCSAuditActor] != "alice@corp.com" {
					t.Errorf("probe %s missing Layer 3 GCS actor attribution", probeID)
				}
				opts := protocol.AzureHeaderOptions{
					ETag: protocol.FormatAzureETag(0x08DCE00000000001),
				}
				if _, ok := probe.Headers["etag"]; !ok {
					opts.ETag = ""
				}
				switch probeID {
				case "azure-blob.GET.206.2026-10-06":
					_, _, _ = protocol.SetAzureCommonHeaders(w.Header(), r, opts)
					w.Header().Set("Content-Type", "application/octet-stream")
					w.Header().Set("X-Ms-Access-Tier", "Hot")
					w.Header().Set("X-Ms-Access-Tier-Inferred", "true")
					w.Header().Set("X-Ms-Blob-Content-Md5", protocol.ChecksumMD5Base64(blobPayload))
					w.Header().Set("X-Ms-Blob-Type", "BlockBlob")
					w.Header().Set("X-Ms-Creation-Time", time.Now().UTC().Format(http.TimeFormat))
					w.Header().Set("X-Ms-Lease-State", "available")
					w.Header().Set("X-Ms-Lease-Status", "unlocked")
					w.Header().Set("X-Ms-Server-Encrypted", "true")
					w.WriteHeader(probe.StatusCode)
					_, _ = w.Write(blobPayload)
				case "azure-blob.PUT.201.2026-10-06":
					_, _, _ = protocol.SetAzureCommonHeaders(w.Header(), r, opts)
					w.Header().Set("X-Ms-Content-Crc64", protocol.ChecksumAzureCRC64Base64(blobPayload))
					w.Header().Set("X-Ms-Request-Server-Encrypted", "true")
					w.WriteHeader(probe.StatusCode)
				case "azure-queue.DELETE.204.2026-10-06", "azure-queue.PUT.201.2026-10-06":
					_, _, _ = protocol.SetAzureCommonHeaders(w.Header(), r, opts)
					w.WriteHeader(probe.StatusCode)
				case "azure-queue.POST.201.2026-10-06":
					_, _, _ = protocol.SetAzureCommonHeaders(w.Header(), r, opts)
					w.Header().Set("Content-Type", protocol.ContentTypeAzureXML)
					w.WriteHeader(probe.StatusCode)
					_, _ = w.Write([]byte(`<QueueMessagesList/>`))
				case "azure-table.GET.200.2019-02-02", "azure-table.POST.201.2019-02-02":
					return protocol.WriteAzureJSONResponse(w, r, probe.StatusCode, protocol.ContentTypeAzureODataMinimal, map[string]any{"PartitionKey": "pk1"}, opts)
				case "azure-table.PATCH.204.2019-02-02":
					return protocol.WriteAzureJSONResponse(w, r, probe.StatusCode, "", nil, opts)
				}
				return nil
			}
			return &errmap.DomainError{Kind: errmap.KindNotFound, Message: "unknown test probe"}
		},
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	defer pipeline.Telemetry.Shutdown(context.Background())

	now := time.Now().UTC()
	aliceJWT := fix.signRS256(t, "alice@corp.com", "8f3b21c4-0000-4000-8000-000000000001", "tenant-corp", now.Add(time.Hour))

	// Step 1: Unsigned STS AssumeRoleWithWebIdentity through Pipeline to mint ASIA... + sealed SessionToken.
	arwiForm := url.Values{
		"Action":           {"AssumeRoleWithWebIdentity"},
		"Version":          {"2011-06-15"},
		"RoleArn":          {"arn:aws:iam::123456789012:role/OrdersRW"},
		"RoleSessionName":  {"alice@corp.com"},
		"WebIdentityToken": {aliceJWT},
	}.Encode()
	arwiReq := httptest.NewRequest(http.MethodPost, "http://bridge.local/", strings.NewReader(arwiForm))
	arwiReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	arwiReq.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	arwiRec := httptest.NewRecorder()
	pipeline.ServeHTTP(arwiRec, arwiReq)

	if arwiRec.Code != http.StatusOK {
		t.Fatalf("AssumeRoleWithWebIdentity status=%d body=%s", arwiRec.Code, arwiRec.Body.String())
	}
	var arwiResp struct {
		Result struct {
			Credentials struct {
				AccessKeyId     string `xml:"AccessKeyId"`
				SecretAccessKey string `xml:"SecretAccessKey"`
				SessionToken    string `xml:"SessionToken"`
			} `xml:"Credentials"`
		} `xml:"AssumeRoleWithWebIdentityResult"`
	}
	if err := xml.Unmarshal(arwiRec.Body.Bytes(), &arwiResp); err != nil {
		t.Fatalf("unmarshal ARWI: %v", err)
	}
	creds := arwiResp.Result.Credentials

	// Step 2: Drive ALL 31 AWS golden probes with genuine SigV4 through live Pipeline!
	for probeID, probe := range awsGolden.Probes {
		t.Run("AWS/"+probeID, func(t *testing.T) {
			req, body, sigSvc := buildSignedAWSProbeRequest(probeID)
			req.Header.Set("X-Test-Probe-Id", probeID)
			req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
			auth.SignAWSV4Request(req, body, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, "us-east-2", sigSvc, now)

			rec := httptest.NewRecorder()
			pipeline.ServeHTTP(rec, req)

			if rec.Code != probe.HTTPStatusCode {
				t.Fatalf("status=%d want %d body=%s", rec.Code, probe.HTTPStatusCode, rec.Body.String())
			}
			for hk, wantVal := range probe.Headers {
				switch hk {
				case "connection", "date", "server", "content-length", "last-modified":
					continue
				case "x-amz-crc32":
					got := rec.Header().Get("X-Amz-Crc32")
					wantCRC := protocol.FormatAWSCrc32Header(protocol.CRC32IEEE(rec.Body.Bytes()))
					if got == "" || got != wantCRC {
						t.Errorf("x-amz-crc32 = %q, want %q", got, wantCRC)
					}
				case "etag":
					if rec.Header().Get("ETag") == "" {
						t.Errorf("missing ETag")
					}
				default:
					got := rec.Header().Get(hk)
					if wantVal == "<VOLATILE>" {
						if got == "" {
							t.Errorf("missing required header %q", hk)
						}
					} else if got != wantVal {
						t.Errorf("header %q = %q, want %q", hk, got, wantVal)
					}
				}
			}
			if _, wantsCRC := probe.Headers["x-amz-crc32"]; !wantsCRC && rec.Header().Get("X-Amz-Crc32") != "" {
				t.Errorf("unexpected x-amz-crc32 on %s", probeID)
			}
			if probeID == "sts.GetCallerIdentity.200" {
				var gci struct {
					Result struct {
						Account string `xml:"Account"`
						Arn     string `xml:"Arn"`
						UserId  string `xml:"UserId"`
					} `xml:"GetCallerIdentityResult"`
				}
				if err := xml.Unmarshal(rec.Body.Bytes(), &gci); err != nil {
					t.Fatalf("unmarshal GetCallerIdentity: %v", err)
				}
				if gci.Result.Account != "123456789012" || !strings.Contains(gci.Result.Arn, "alice@corp.com") || gci.Result.UserId == "" {
					t.Fatalf("unexpected GetCallerIdentity body: %+v", gci.Result)
				}
			}
		})
	}

	// Step 3: Drive ALL 8 Azure golden probes with real RS256 Bearer JWT through live Pipeline!
	for probeID, probe := range azGolden.Probes {
		t.Run("Azure/"+probeID, func(t *testing.T) {
			reqVer := probe.Headers["x-ms-version"]
			method := strings.Split(probeID, ".")[1]
			urlPath := "/mycontainer/myblob"
			if strings.HasPrefix(probeID, "azure-queue.") {
				urlPath = "/myqueue/messages"
			} else if strings.HasPrefix(probeID, "azure-table.") {
				urlPath = "/Orders(PartitionKey='pk1',RowKey='rk1')"
			}
			req := httptest.NewRequest(method, "http://myacct.blob.core.windows.net"+urlPath, nil)
			req.Header.Set("Authorization", "Bearer "+aliceJWT)
			req.Header.Set("x-ms-version", reqVer)
			req.Header.Set("x-ms-client-request-id", "client-req-39")
			req.Header.Set("X-Test-Probe-Id", probeID)
			if strings.HasPrefix(probeID, "azure-table.") {
				req.Header.Set("Accept", "application/json;odata=minimalmetadata")
			}

			rec := httptest.NewRecorder()
			pipeline.ServeHTTP(rec, req)

			if rec.Code != probe.StatusCode {
				t.Fatalf("status=%d want %d body=%s", rec.Code, probe.StatusCode, rec.Body.String())
			}
			for hk, wantVal := range probe.Headers {
				got := rec.Header().Get(hk)
				switch wantVal {
				case "<VOLATILE>", "<ETAG_PRESENT>":
					if got == "" {
						t.Errorf("missing Azure header %q", hk)
					}
				default:
					if got != wantVal {
						t.Errorf("Azure header %q = %q, want %q", hk, got, wantVal)
					}
				}
			}
		})
	}

	// 30 non-STS AWS probes + 8 Azure probes = 38 handler invocations all received L1 token & L2 reason!
	if handlerSawFederatedToken.Load() != 38 || handlerSawRequestReason.Load() != 38 {
		t.Fatalf("handler attribution counts: token=%d reason=%d, want 38, 38",
			handlerSawFederatedToken.Load(), handlerSawRequestReason.Load())
	}
	// Total Audit L4 records: 1 ARWI + 31 AWS (30 ALLOW + 1 failed conditional PutItem ERROR) + 8 Azure = 40 records with traceId!
	if auditSink.Len() != 40 {
		t.Fatalf("audit L4 records = %d, want 40", auditSink.Len())
	}
	errorCount := 0
	for i, r := range auditSink.Records() {
		if r.SchemaVersion != audit.SchemaVersionV1 || !r.ActorVerified {
			t.Fatalf("audit record[%d] schema/actor mismatch: %+v", i, r)
		}
		if r.SourceOperation.Service == "dynamodb" && r.SourceOperation.Action == "PutItem" && r.Decision == audit.DecisionError {
			errorCount++
			if r.ErrorCode == "" {
				t.Fatalf("audit record[%d] failed conditional PutItem missing ErrorCode: %+v", i, r)
			}
			continue
		}
		if r.Decision != audit.DecisionAllow {
			t.Fatalf("audit record[%d] mismatch: %+v", i, r)
		}
	}
	if errorCount != 1 {
		t.Fatalf("expected exactly 1 ERROR audit record for dynamodb.PutItem.400, got %d", errorCount)
	}
}

func buildSignedAWSProbeRequest(probeID string) (*http.Request, []byte, string) {
	parts := strings.Split(probeID, ".")
	svc, op := parts[0], parts[1]

	switch svc {
	case "sts":
		body := []byte("Action=" + op + "&Version=2011-06-15")
		req := httptest.NewRequest(http.MethodPost, "http://sts.bridge.local/", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		return req, body, "sts"
	case "sns":
		body := []byte("Action=" + op + "&Version=2010-03-31")
		req := httptest.NewRequest(http.MethodPost, "http://sns.bridge.local/", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		return req, body, "sns"
	case "dynamodb":
		body := []byte(`{"TableName":"orders"}`)
		req := httptest.NewRequest(http.MethodPost, "http://dynamodb.bridge.local/", bytes.NewReader(body))
		req.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
		req.Header.Set("X-Amz-Target", "DynamoDB_20120810."+op)
		return req, body, "dynamodb"
	case "sqs":
		body := []byte(`{"QueueName":"orders"}`)
		req := httptest.NewRequest(http.MethodPost, "http://sqs.bridge.local/", bytes.NewReader(body))
		req.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
		req.Header.Set("X-Amz-Target", "AmazonSQS."+op)
		return req, body, "sqs"
	case "events":
		body := []byte(`{}`)
		req := httptest.NewRequest(http.MethodPost, "http://events.bridge.local/", bytes.NewReader(body))
		req.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
		req.Header.Set("X-Amz-Target", "AWSEvents."+op)
		return req, body, "events"
	case "kms":
		body := []byte(`{}`)
		req := httptest.NewRequest(http.MethodPost, "http://kms.bridge.local/", bytes.NewReader(body))
		req.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
		req.Header.Set("X-Amz-Target", "TrentService."+op)
		return req, body, "kms"
	case "secretsmanager":
		body := []byte(`{}`)
		req := httptest.NewRequest(http.MethodPost, "http://sm.bridge.local/", bytes.NewReader(body))
		req.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
		req.Header.Set("X-Amz-Target", "secretsmanager."+op)
		return req, body, "secretsmanager"
	case "ssm":
		body := []byte(`{}`)
		req := httptest.NewRequest(http.MethodPost, "http://ssm.bridge.local/", bytes.NewReader(body))
		req.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
		req.Header.Set("X-Amz-Target", "AmazonSSM."+op)
		return req, body, "ssm"
	case "s3":
		method := http.MethodGet
		p := "/my-bucket/my-object"
		var body []byte
		switch op {
		case "CreateBucket":
			method, p = http.MethodPut, "/my-bucket"
		case "DeleteBucket":
			method, p = http.MethodDelete, "/my-bucket"
		case "DeleteObject":
			method = http.MethodDelete
		case "PutObject":
			method, body = http.MethodPut, []byte("hello-s3-bridge")
		}
		req := httptest.NewRequest(method, "http://s3.bridge.local"+p, bytes.NewReader(body))
		return req, body, "s3"
	default:
		req := httptest.NewRequest(http.MethodPost, "http://bridge.local/", nil)
		return req, nil, svc
	}
}

func TestPipelineDenyAuditUnderMinimalProfileAndCPGuard(t *testing.T) {
	fix := newPipelineOIDCFixture(t)
	sink := audit.NewMemorySink()
	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileMinimal, // Strictest suppression profile: DENY MUST STILL EMIT!
		Sink:    sink,
	})
	if err != nil {
		t.Fatalf("NewEmitter: %v", err)
	}

	authenticator, _ := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:         auth.AuthModeFederatedPrincipal,
		AccountID:    "123456789012",
		JWKSVerifier: fix.verifier,
		Sealer:       fix.sealer,
	})
	stsBroker, _ := auth.NewSTSBroker(auth.STSBrokerConfig{
		Mode:         auth.AuthModeFederatedPrincipal,
		AccountID:    "123456789012",
		Sealer:       fix.sealer,
		JWKSVerifier: fix.verifier,
	})

	var resourceExists atomic.Bool
	pipeline, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "deny-test-bridge",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			CPGuard: cpguard.Config{
				AutoProvisionDev:    false,
				AllowDestructiveDev: true, // Still MUST deny destructive when AutoProvisionDev=false!
				TerraformModule:     "terraform/modules/aws-dynamodb",
			},
			Audit: audit.Config{Profile: audit.ProfileMinimal},
		},
		Authenticator: authenticator,
		STSBroker:     stsBroker,
		AuditEmitter:  emitter,
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			switch {
			case cls.Service == "dynamodb" && cls.Operation == "CreateTable":
				return cpguard.EvalRequest{
					Operation: "CreateTable",
					Class:     cpguard.ClassControlWrite,
					Resource:  "orders",
					Checker: func(context.Context, string) (bool, error) {
						return resourceExists.Load(), nil
					},
				}, true
			case cls.Protocol == protocol.ProtocolAWSS3RESTXML && r.Method == http.MethodDelete:
				return cpguard.EvalRequest{
					Operation: "DeleteBucket",
					Class:     cpguard.ClassControlDestructive,
					Resource:  "prod-bucket",
				}, true
			case cls.Protocol == protocol.ProtocolAzureREST && r.Method == http.MethodPut && r.URL.Query().Get("restype") == "container":
				return cpguard.EvalRequest{
					Operation: "CreateContainer",
					Class:     cpguard.ClassControlWrite,
					Resource:  "prod-container",
					Checker:   func(context.Context, string) (bool, error) { return false, nil },
				}, true
			default:
				return cpguard.EvalRequest{}, false
			}
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			return protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{"Status": "ACTIVE"}, protocol.AWSJSONResponseOptions{
				Version:      "1.0",
				IncludeCRC32: true,
			})
		},
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	defer pipeline.Telemetry.Shutdown(context.Background())

	now := time.Now().UTC()

	// 1. Bad SigV4 on DynamoDB PutItem -> 400 InvalidSignatureException + x-amz-crc32 + L4 DENY.
	badDDB := httptest.NewRequest(http.MethodPost, "http://ddb.local/", strings.NewReader(`{}`))
	badDDB.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
	badDDB.Header.Set("X-Amz-Target", "DynamoDB_20120810.PutItem")
	auth.SignAWSV4Request(badDDB, []byte(`{}`), "ASIABADKEY1234567890", "secret", "v1.aead.sw.tampered", "us-east-1", "dynamodb", now)
	rec1 := httptest.NewRecorder()
	pipeline.ServeHTTP(rec1, badDDB)
	if rec1.Code != http.StatusBadRequest || rec1.Header().Get("X-Amz-Crc32") == "" {
		t.Fatalf("bad SigV4 DDB: status=%d crc32=%q body=%s", rec1.Code, rec1.Header().Get("X-Amz-Crc32"), rec1.Body.String())
	}

	// 2. Tampered X-Amz-Security-Token on S3 GetObject -> 403 S3 XML + L4 DENY.
	badS3 := httptest.NewRequest(http.MethodGet, "http://s3.local/bucket/key", nil)
	auth.SignAWSV4Request(badS3, nil, "ASIABADKEY1234567890", "secret", "v1.aead.sw.tampered", "us-east-1", "s3", now)
	rec2 := httptest.NewRecorder()
	pipeline.ServeHTTP(rec2, badS3)
	if rec2.Code != http.StatusForbidden || !strings.Contains(rec2.Body.String(), "<Error>") {
		t.Fatalf("tampered S3: status=%d body=%s", rec2.Code, rec2.Body.String())
	}

	// 3. alg:none / expired Entra Bearer JWT on Azure Blob GET -> 401 Azure Storage XML + L4 DENY.
	badAz := httptest.NewRequest(http.MethodGet, "http://acct.blob.core.windows.net/c/b", nil)
	badAz.Header.Set("x-ms-version", "2026-10-06")
	badAz.Header.Set("Authorization", "Bearer eyJhbGciOiJub25lIn0.eyJzdWIiOiJldmlsIn0.sig")
	rec3 := httptest.NewRecorder()
	pipeline.ServeHTTP(rec3, badAz)
	if rec3.Code != http.StatusUnauthorized || rec3.Header().Get("X-Ms-Error-Code") != "AuthenticationFailed" {
		t.Fatalf("forged Azure JWT: status=%d hdrs=%v body=%s", rec3.Code, rec3.Header(), rec3.Body.String())
	}

	// 4. Bad JWT on STS AssumeRoleWithWebIdentity -> 400 STS XML + L4 DENY.
	badSTSForm := url.Values{
		"Action":           {"AssumeRoleWithWebIdentity"},
		"Version":          {"2011-06-15"},
		"RoleArn":          {"arn:aws:iam::123456789012:role/Orders"},
		"RoleSessionName":  {"evil"},
		"WebIdentityToken": {"eyJhbGciOiJub25lIn0.eyJzdWIiOiJldmlsIn0.sig"},
	}.Encode()
	badSTS := httptest.NewRequest(http.MethodPost, "http://sts.local/", strings.NewReader(badSTSForm))
	badSTS.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec4 := httptest.NewRecorder()
	pipeline.ServeHTTP(rec4, badSTS)
	if rec4.Code != http.StatusBadRequest || !strings.Contains(rec4.Body.String(), "InvalidIdentityToken") {
		t.Fatalf("bad STS JWT: status=%d body=%s", rec4.Code, rec4.Body.String())
	}

	// Mint valid session for CPGuard tests.
	validJWT := fix.signRS256(t, "alice@corp.com", "oid-1", "tid-1", now.Add(time.Hour))
	goodSTSForm := url.Values{
		"Action":           {"AssumeRoleWithWebIdentity"},
		"Version":          {"2011-06-15"},
		"RoleArn":          {"arn:aws:iam::123456789012:role/Orders"},
		"RoleSessionName":  {"alice"},
		"WebIdentityToken": {validJWT},
	}.Encode()
	goodSTSReq := httptest.NewRequest(http.MethodPost, "http://sts.local/", strings.NewReader(goodSTSForm))
	goodSTSReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	goodSTSRec := httptest.NewRecorder()
	pipeline.ServeHTTP(goodSTSRec, goodSTSReq)
	var arwi struct {
		Result struct {
			Credentials struct {
				AccessKeyId     string `xml:"AccessKeyId"`
				SecretAccessKey string `xml:"SecretAccessKey"`
				SessionToken    string `xml:"SessionToken"`
			} `xml:"Credentials"`
		} `xml:"AssumeRoleWithWebIdentityResult"`
	}
	_ = xml.Unmarshal(goodSTSRec.Body.Bytes(), &arwi)
	creds := arwi.Result.Credentials

	// 5. CPGuard denies DynamoDB CreateTable when non-existent -> 400 AccessDeniedException + x-amz-crc32 + Terraform msg + L4 DENY.
	resourceExists.Store(false)
	ctBody := []byte(`{"TableName":"orders"}`)
	ctReq := httptest.NewRequest(http.MethodPost, "http://ddb.local/", bytes.NewReader(ctBody))
	ctReq.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
	ctReq.Header.Set("X-Amz-Target", "DynamoDB_20120810.CreateTable")
	auth.SignAWSV4Request(ctReq, ctBody, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, "us-east-1", "dynamodb", now)
	rec5 := httptest.NewRecorder()
	pipeline.ServeHTTP(rec5, ctReq)
	if rec5.Code != http.StatusBadRequest || rec5.Header().Get("X-Amz-Crc32") == "" || !strings.Contains(rec5.Body.String(), "AccessDeniedException") || !strings.Contains(rec5.Body.String(), "Terraform") {
		t.Fatalf("CPGuard DDB CreateTable deny: status=%d body=%s", rec5.Code, rec5.Body.String())
	}

	// 6. CPGuard denies S3 DeleteBucket even when AllowDestructiveDev=true (because AutoProvisionDev=false) -> 403 S3 XML + L4 DENY.
	delS3 := httptest.NewRequest(http.MethodDelete, "http://s3.local/prod-bucket", nil)
	auth.SignAWSV4Request(delS3, nil, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, "us-east-1", "s3", now)
	rec6 := httptest.NewRecorder()
	pipeline.ServeHTTP(rec6, delS3)
	if rec6.Code != http.StatusForbidden || !strings.Contains(rec6.Body.String(), "<Code>AccessDenied</Code>") {
		t.Fatalf("CPGuard S3 DeleteBucket deny: status=%d body=%s", rec6.Code, rec6.Body.String())
	}

	// 7. CPGuard denies Azure Blob CreateContainer -> 403 AuthorizationPermissionMismatch + L4 DENY.
	azCC := httptest.NewRequest(http.MethodPut, "http://acct.blob.core.windows.net/prod-container?restype=container", nil)
	azCC.Header.Set("x-ms-version", "2026-10-06")
	azCC.Header.Set("Authorization", "Bearer "+validJWT)
	rec7 := httptest.NewRecorder()
	pipeline.ServeHTTP(rec7, azCC)
	if rec7.Code != http.StatusForbidden || rec7.Header().Get("X-Ms-Error-Code") != "AuthorizationPermissionMismatch" {
		t.Fatalf("CPGuard Azure CreateContainer deny: status=%d hdrs=%v body=%s", rec7.Code, rec7.Header(), rec7.Body.String())
	}

	// 8. CPGuard allows idempotent CreateTable when resourceExists == true -> 200 OK + L4 ALLOW (ADMIN_WRITE emits even in minimal!).
	resourceExists.Store(true)
	ctReq2 := httptest.NewRequest(http.MethodPost, "http://ddb.local/", bytes.NewReader(ctBody))
	ctReq2.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
	ctReq2.Header.Set("X-Amz-Target", "DynamoDB_20120810.CreateTable")
	auth.SignAWSV4Request(ctReq2, ctBody, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, "us-east-1", "dynamodb", now)
	rec8 := httptest.NewRecorder()
	pipeline.ServeHTTP(rec8, ctReq2)
	if rec8.Code != http.StatusOK {
		t.Fatalf("CPGuard idempotent CreateTable: status=%d body=%s", rec8.Code, rec8.Body.String())
	}

	// Verify all 7 DENY events were emitted despite AUDIT_PROFILE=minimal!
	denyCount := 0
	for _, r := range sink.Records() {
		if r.Decision == audit.DecisionDeny {
			denyCount++
		}
	}
	if denyCount != 7 {
		t.Fatalf("DENY records under AUDIT_PROFILE=minimal = %d, want 7", denyCount)
	}
}

func TestConfigWorkloadPassthroughLoopbackGuardAndCrossPrincipalCacheIsolation(t *testing.T) {
	// 1. Fatal refusal of WORKLOAD_PASSTHROUGH on non-loopback addresses.
	for _, badAddr := range []string{"0.0.0.0:8081", ":8081", "[::]:8081", "10.128.0.5:8081"} {
		_, err := bridgecore.ConfigFromLookup(func(k string) (string, bool) {
			switch k {
			case auth.EnvAuthMode:
				return "WORKLOAD_PASSTHROUGH", true
			case auth.EnvListenAddr:
				return badAddr, true
			default:
				return "", false
			}
		})
		if !errors.Is(err, bridgecore.ErrNonLoopbackPassthrough) || !errors.Is(err, auth.ErrNonLoopbackPassthrough) {
			t.Errorf("addr %q: err = %v, want shared ErrNonLoopbackPassthrough", badAddr, err)
		}
	}

	// Accepted loopback addresses and break-glass override.
	for _, okAddr := range []string{"127.0.0.1:0", "[::1]:0", "localhost:0"} {
		cfg, err := bridgecore.ConfigFromLookup(func(k string) (string, bool) {
			switch k {
			case auth.EnvAuthMode:
				return "WORKLOAD_PASSTHROUGH", true
			case auth.EnvListenAddr:
				return okAddr, true
			default:
				return "", false
			}
		})
		if err != nil || cfg.ListenAddr != okAddr {
			t.Errorf("loopback %q failed: cfg=%+v err=%v", okAddr, cfg, err)
		}
	}
	if _, err := bridgecore.ConfigFromLookup(func(k string) (string, bool) {
		switch k {
		case auth.EnvAuthMode:
			return "WORKLOAD_PASSTHROUGH", true
		case auth.EnvListenAddr:
			return "0.0.0.0:8081", true
		case auth.EnvAllowNonLoopbackPassthrough:
			return "true", true
		default:
			return "", false
		}
	}); err != nil {
		t.Errorf("break-glass override failed: %v", err)
	}

	// 2. Cross-principal cache isolation & zero-wipe.
	pc, err := cache.New(cache.Config{DisableJitter: true})
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	aliceKey := cache.Key{Principal: "alice@corp.com", Namespace: "secretsmanager", Resource: "prod/api-key"}
	bobKey := cache.Key{Principal: "bob@corp.com", Namespace: "secretsmanager", Resource: "prod/api-key"}
	_ = pc.Set(aliceKey, []byte("alice-secret-value"), time.Minute)
	if got, hit, _ := pc.Get(context.Background(), bobKey); hit || got != nil {
		t.Fatalf("cross-principal leak: bob saw %q", string(got))
	}
	_ = pc.Set(bobKey, []byte("bob-secret-value"), time.Minute)
	gotAlice, hitA, _ := pc.Get(context.Background(), aliceKey)
	gotBob, hitB, _ := pc.Get(context.Background(), bobKey)
	if !hitA || !hitB || string(gotAlice) != "alice-secret-value" || string(gotBob) != "bob-secret-value" {
		t.Fatalf("unexpected cache values: alice=%q bob=%q", string(gotAlice), string(gotBob))
	}
	cache.Zero(gotAlice)
	cache.Zero(gotBob)
	_ = pc.Close()
}

func TestServerHealthReadinessDrainMetricsAndGracefulShutdown(t *testing.T) {
	pipeline, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "lifecycle-bridge",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal, // Strict auth active; health/metrics MUST still return 200!
		},
		GCPBackendName: "firestore",
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			codec.UnmappedFeatureReporterFromContext(r.Context()).ReportUnmappedFeature(r.Context(), "lifecycle-bridge", "Streams", "info")
			w.WriteHeader(http.StatusOK)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	// Attach a real lease.Manager wired to pipeline.Telemetry.Metrics and a shutdown hook!
	leaseMgr, err := lease.NewManager(lease.Config{
		BridgeName:     "lifecycle-bridge",
		RenewInterval:  time.Second,
		ExtendDuration: 2 * time.Second,
		MaxLifetime:    time.Minute,
		Metrics:        pipeline.Telemetry.Metrics,
		ModifyAckDeadline: func(context.Context, lease.LeaseInfo, time.Duration) error {
			return nil
		},
	})
	if err != nil {
		t.Fatalf("lease.NewManager: %v", err)
	}
	_, err = leaseMgr.Acquire(context.Background(), lease.AcquireRequest{AckID: "ack-1", Duration: 30 * time.Second})
	if err != nil {
		t.Fatalf("lease.Acquire: %v", err)
	}

	// Record backend duration + unmapped feature + 1 request so ALL 5 mandatory metrics appear in /metrics!
	pipeline.Telemetry.Metrics.ObserveBackendDuration("lifecycle-bridge", "dynamodb.GetItem", "firestore", 5*time.Millisecond)
	pipeline.Telemetry.Metrics.RecordUnmappedFeature("lifecycle-bridge", "GlobalTables")

	var hookRan atomic.Bool
	srv, err := bridgecore.NewServer(bridgecore.ServerOptions{
		Pipeline: pipeline,
		ShutdownHooks: []bridgecore.ShutdownHook{
			func(ctx context.Context) error {
				hookRan.Store(true)
				return leaseMgr.Shutdown(ctx)
			},
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ln)
	}()

	baseURL := "http://" + ln.Addr().String()
	client := &http.Client{Timeout: 5 * time.Second}

	// 1. Unauthenticated /healthz/live and /healthz/ready return 200 OK despite FEDERATED_PRINCIPAL!
	for _, ep := range []string{"/healthz/live", "/healthz/ready"} {
		resp, err := client.Get(baseURL + ep)
		if err != nil {
			t.Fatalf("GET %s: %v", ep, err)
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", ep, resp.StatusCode)
		}
	}

	// 2. S3 bucket-name collision guard: SigV4 GET /metrics MUST NOT bypass auth!
	s3MetricsReq, _ := http.NewRequest(http.MethodGet, baseURL+"/metrics", nil)
	auth.SignAWSV4Request(s3MetricsReq, nil, "ASIAFAKE123456789012", "secret", "v1.aead.sw.fake", "us-east-1", "s3", time.Now().UTC())
	s3MetricsResp, err := client.Do(s3MetricsReq)
	if err != nil {
		t.Fatalf("S3 GET /metrics: %v", err)
	}
	_, _ = io.ReadAll(s3MetricsResp.Body)
	_ = s3MetricsResp.Body.Close()
	if s3MetricsResp.StatusCode != http.StatusForbidden {
		t.Fatalf("S3 SigV4 GET /metrics status = %d, want 403 (must not bypass auth)", s3MetricsResp.StatusCode)
	}

	// 3. Unauthenticated Prometheus /metrics scrape contains ALL 5 mandatory metrics!
	mResp, err := client.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	mBody, _ := io.ReadAll(mResp.Body)
	_ = mResp.Body.Close()
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", mResp.StatusCode)
	}
	metricsText := string(mBody)
	for _, wantMetric := range []string{
		"gcp_bridge_requests_total",
		"gcp_bridge_translation_duration_seconds",
		"gcp_bridge_backend_duration_seconds",
		"gcp_bridge_unmapped_feature_warnings_total",
		"gcp_bridge_active_leases",
	} {
		if !strings.Contains(metricsText, wantMetric) {
			t.Errorf("GET /metrics missing mandatory metric %q:\n%s", wantMetric, metricsText)
		}
	}

	// 4. Graceful Shutdown transitions /healthz/ready to 503 immediately, runs hooks, zeros active leases!
	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatalf("Server.Shutdown: %v", err)
	}
	if err := <-serveDone; err != nil {
		t.Fatalf("Server.Serve returned error after Shutdown: %v", err)
	}
	if !hookRan.Load() {
		t.Fatalf("shutdown hook did not run")
	}
	if !pipeline.Telemetry.Readiness.IsDraining() {
		t.Fatalf("readiness was not marked draining on Shutdown")
	}
	if leaseMgr.ActiveCount() != 0 {
		t.Fatalf("leaseMgr.ActiveCount after Shutdown = %d, want 0", leaseMgr.ActiveCount())
	}

	// Direct check on readiness handler proves 503 Service Unavailable after drain.
	drainRec := httptest.NewRecorder()
	pipeline.ServeHTTP(drainRec, httptest.NewRequest(http.MethodGet, "/healthz/ready", nil))
	if drainRec.Code != http.StatusServiceUnavailable || !strings.Contains(drainRec.Body.String(), "draining") {
		t.Fatalf("post-shutdown /healthz/ready status=%d body=%s", drainRec.Code, drainRec.Body.String())
	}
}

// --- Round 2 Regression Tests ---

func TestPipelineSTSAssumeRoleWithWebIdentityAuditNonRepudiation(t *testing.T) {
	now := time.Now().UTC()
	fix := newPipelineOIDCFixture(t)
	sink := audit.NewMemorySink()
	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileComplianceStrict,
		Sink:    sink,
	})
	if err != nil {
		t.Fatalf("NewEmitter: %v", err)
	}
	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:            auth.AuthModeFederatedPrincipal,
		AccountID:       "123456789012",
		WorkforcePoolID: "corp-workforce-pool",
		JWKSVerifier:    fix.verifier,
		TokenExchanger:  fix.exchanger,
		Sealer:          fix.sealer,
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	stsBroker, err := auth.NewSTSBroker(auth.STSBrokerConfig{
		Mode:            auth.AuthModeFederatedPrincipal,
		AccountID:       "123456789012",
		WorkforcePoolID: "corp-workforce-pool",
		Sealer:          fix.sealer,
		JWKSVerifier:    fix.verifier,
		TokenExchanger:  fix.exchanger,
	})
	if err != nil {
		t.Fatalf("NewSTSBroker: %v", err)
	}

	pipeline, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "sts-audit-bridge",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			Audit:      audit.Config{Profile: audit.ProfileComplianceStrict},
		},
		Authenticator: authenticator,
		STSBroker:     stsBroker,
		AuditEmitter:  emitter,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	// Verified JWT belongs to real-alice@corp.example, while caller submits spoofed RoleSessionName!
	realJWT := fix.signRS256(t, "real-alice@corp.example", "oid-real-alice", "tid-corp-1", now.Add(time.Hour))
	form := url.Values{
		"Action":           {"AssumeRoleWithWebIdentity"},
		"Version":          {"2011-06-15"},
		"RoleArn":          {"arn:aws:iam::123456789012:role/FinanceReadOnly"},
		"RoleSessionName":  {"spoofed-cfo@corp.example"},
		"WebIdentityToken": {realJWT},
	}.Encode()
	req := httptest.NewRequest(http.MethodPost, "http://sts.local/", strings.NewReader(form))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	pipeline.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("AssumeRoleWithWebIdentity status=%d body=%s", rec.Code, rec.Body.String())
	}

	records := sink.Records()
	if len(records) != 1 {
		t.Fatalf("expected 1 L4 audit record, got %d (%+v)", len(records), records)
	}
	got := records[0]
	if got.Decision != audit.DecisionAllow || !got.ActorVerified {
		t.Fatalf("expected ALLOW + ActorVerified=true, got %+v", got)
	}
	if got.SourcePrincipal.FederatedSubject != "real-alice@corp.example" {
		t.Fatalf("audit spoofing! FederatedSubject = %q, want %q", got.SourcePrincipal.FederatedSubject, "real-alice@corp.example")
	}
	if got.SourcePrincipal.ARN == "" || got.SourcePrincipal.AccessKeyID == "" {
		t.Fatalf("expected non-empty ARN and AccessKeyID, got %+v", got.SourcePrincipal)
	}
	if got.SourcePrincipal.ObjectID != "oid-real-alice" || got.SourcePrincipal.TenantID != "tid-corp-1" {
		t.Fatalf("expected verified oid/tid, got %+v", got.SourcePrincipal)
	}
	if got.GCPIdentity.Principal == "" {
		t.Fatalf("expected non-empty GCPIdentity.Principal, got %+v", got.GCPIdentity)
	}
}

func TestPipelineDomainError403And401WithoutKindEmitL4DenyUnderMinimal(t *testing.T) {
	now := time.Now().UTC()
	fix := newPipelineOIDCFixture(t)
	sink := audit.NewMemorySink()
	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileMinimal,
		Sink:    sink,
	})
	if err != nil {
		t.Fatalf("NewEmitter: %v", err)
	}
	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:           auth.AuthModeFederatedPrincipal,
		JWKSVerifier:   fix.verifier,
		TokenExchanger: fix.exchanger,
		Sealer:         fix.sealer,
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	var returnStatus int
	pipeline, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "deny-minimal-bridge",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			Audit:      audit.Config{Profile: audit.ProfileMinimal},
		},
		Authenticator: authenticator,
		AuditEmitter:  emitter,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			// Deliberately omit Kind to verify HTTPStatus/written status still emits L4 DENY!
			return &errmap.DomainError{
				HTTPStatus: returnStatus,
				Code:       "AuthorizationFailure",
				Message:    "denied by backend policy",
			}
		},
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	validJWT := fix.signRS256(t, "alice@corp.example", "oid-1", "tid-1", now.Add(time.Hour))

	for idx, status := range []int{http.StatusForbidden, http.StatusUnauthorized} {
		returnStatus = status
		req := httptest.NewRequest(http.MethodGet, "http://acct.blob.core.windows.net/c1/b1", nil)
		req.Header.Set("x-ms-version", "2026-10-06")
		req.Header.Set("Authorization", "Bearer "+validJWT)
		rec := httptest.NewRecorder()
		pipeline.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("case %d: HTTP status = %d, want %d (body=%s)", idx, rec.Code, status, rec.Body.String())
		}
	}

	recs := sink.Records()
	if len(recs) != 2 {
		t.Fatalf("expected 2 L4 DENY records under AUDIT_PROFILE=minimal, got %d (%+v)", len(recs), recs)
	}
	for i, r := range recs {
		if r.Decision != audit.DecisionDeny {
			t.Errorf("record[%d].Decision = %q, want DENY", i, r.Decision)
		}
		if r.ErrorCode != "AuthorizationFailure" {
			t.Errorf("record[%d].ErrorCode = %q, want AuthorizationFailure", i, r.ErrorCode)
		}
	}
}

func TestPipelineMetricsBypassBlocksAzureSASAndBearerCollisions(t *testing.T) {
	fix := newPipelineOIDCFixture(t)
	sink := audit.NewMemorySink()
	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileMinimal,
		Sink:    sink,
	})
	if err != nil {
		t.Fatalf("NewEmitter: %v", err)
	}
	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:           auth.AuthModeFederatedPrincipal,
		JWKSVerifier:   fix.verifier,
		TokenExchanger: fix.exchanger,
		Sealer:         fix.sealer,
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	pipeline, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "metrics-guard-bridge",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			Audit:      audit.Config{Profile: audit.ProfileMinimal},
		},
		Authenticator: authenticator,
		AuditEmitter:  emitter,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	// 1. Plain unauthenticated probes bypass cleanly with 200 OK.
	for _, ep := range []string{"/healthz/live", "/healthz/ready", "/metrics"} {
		rec := httptest.NewRecorder()
		pipeline.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8081"+ep, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("plain GET %s status = %d, want 200", ep, rec.Code)
		}
	}

	// 2. Azure Blob SAS targeting container named "metrics" (without x-ms-version header!) MUST NOT leak Prometheus metrics!
	azSASReq := httptest.NewRequest(http.MethodGet, "http://myacct.blob.core.windows.net/metrics?restype=container&comp=list&sv=2022-11-02&skoid=oid-1&sig=fakesig", nil)
	azSASRec := httptest.NewRecorder()
	pipeline.ServeHTTP(azSASRec, azSASReq)
	if azSASRec.Code == http.StatusOK || strings.Contains(azSASRec.Body.String(), "go_goroutines") || strings.Contains(azSASRec.Body.String(), "gcp_bridge_") {
		t.Fatalf("Azure Blob SAS GET /metrics leaked Prometheus metrics! status=%d body=%s", azSASRec.Code, azSASRec.Body.String())
	}

	// 3. Azure Bearer JWT targeting container named "metrics" MUST NOT leak Prometheus metrics!
	azBearerReq := httptest.NewRequest(http.MethodGet, "http://myacct.blob.core.windows.net/metrics", nil)
	azBearerReq.Header.Set("Authorization", "Bearer malformed.jwt")
	azBearerRec := httptest.NewRecorder()
	pipeline.ServeHTTP(azBearerRec, azBearerReq)
	if azBearerRec.Code != http.StatusUnauthorized || strings.Contains(azBearerRec.Body.String(), "go_goroutines") {
		t.Fatalf("Azure Bearer GET /metrics status=%d body=%s, want 401 without metrics leak", azBearerRec.Code, azBearerRec.Body.String())
	}

	// 4. S3 list-type=2 query targeting bucket named "metrics" MUST NOT leak Prometheus metrics!
	s3ListReq := httptest.NewRequest(http.MethodGet, "http://s3.local/metrics?list-type=2", nil)
	s3ListRec := httptest.NewRecorder()
	pipeline.ServeHTTP(s3ListRec, s3ListReq)
	if s3ListRec.Code == http.StatusOK || strings.Contains(s3ListRec.Body.String(), "go_goroutines") {
		t.Fatalf("S3 list-type=2 GET /metrics leaked Prometheus metrics! status=%d body=%s", s3ListRec.Code, s3ListRec.Body.String())
	}
}

func TestPipelineAzureRESTInvalidAndExpiredBearerJWTReturns401AndEmitsDeny(t *testing.T) {
	now := time.Now().UTC()
	fix := newPipelineOIDCFixture(t)
	sink := audit.NewMemorySink()
	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileMinimal,
		Sink:    sink,
	})
	if err != nil {
		t.Fatalf("NewEmitter: %v", err)
	}
	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:           auth.AuthModeFederatedPrincipal,
		JWKSVerifier:   fix.verifier,
		TokenExchanger: fix.exchanger,
		Sealer:         fix.sealer,
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	pipeline, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "azure-401-bridge",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			Audit:      audit.Config{Profile: audit.ProfileMinimal},
		},
		Authenticator: authenticator,
		AuditEmitter:  emitter,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	expiredJWT := fix.signRS256(t, "alice@corp.example", "oid-1", "tid-1", now.Add(-10*time.Minute))
	cases := []struct {
		name string
		url  string
		tok  string
	}{
		{name: "malformed_blob", url: "http://acct.blob.core.windows.net/c1/b1", tok: "not-a-valid-jwt"},
		{name: "expired_blob", url: "http://acct.blob.core.windows.net/c1/b1", tok: expiredJWT},
		{name: "malformed_cosmos", url: "http://acct.documents.azure.com/dbs/d1/colls/c1/docs", tok: "not-a-valid-jwt"},
		{name: "expired_servicebus", url: "http://bus.servicebus.windows.net/orders/messages", tok: expiredJWT},
	}

	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodGet, tc.url, nil)
		req.Header.Set("x-ms-version", "2026-10-06")
		req.Header.Set("Authorization", "Bearer "+tc.tok)
		rec := httptest.NewRecorder()
		pipeline.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s: HTTP status = %d, want 401 (body=%s)", tc.name, rec.Code, rec.Body.String())
		}
	}

	recs := sink.Records()
	if len(recs) != len(cases) {
		t.Fatalf("L4 DENY count = %d, want %d", len(recs), len(cases))
	}
	for i, r := range recs {
		if r.Decision != audit.DecisionDeny {
			t.Errorf("record[%d].Decision = %q, want DENY", i, r.Decision)
		}
	}
}

func TestPipelineSTSQueryVsFormActionSmugglingRejected(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	fix := newPipelineOIDCFixture(t)

	// --- Scenario A: WORKLOAD_PASSTHROUGH + forged X-Bridge-Actor-Token ---
	t.Run("WorkloadPassthrough_ForgedActorToken_SmuggledGetSessionToken", func(t *testing.T) {
		sink := audit.NewMemorySink()
		emitter, err := audit.NewEmitter(audit.Config{
			Profile: audit.ProfileMinimal,
			Sink:    sink,
		})
		if err != nil {
			t.Fatalf("NewEmitter: %v", err)
		}
		authn, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
			Mode:         auth.AuthModeWorkloadPassthrough,
			AccountID:    "123456789012",
			JWKSVerifier: fix.verifier,
		})
		if err != nil {
			t.Fatalf("NewAuthenticator: %v", err)
		}
		broker, err := auth.NewSTSBroker(auth.STSBrokerConfig{
			Mode:         auth.AuthModeWorkloadPassthrough,
			AccountID:    "123456789012",
			Sealer:       fix.sealer,
			JWKSVerifier: fix.verifier,
		})
		if err != nil {
			t.Fatalf("NewSTSBroker: %v", err)
		}
		pipeline, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
			Config: bridgecore.Config{
				BridgeName: "sts-smuggle-passthrough",
				ListenAddr: "127.0.0.1:0",
				AuthMode:   auth.AuthModeWorkloadPassthrough,
				Audit:      audit.Config{Profile: audit.ProfileMinimal},
			},
			Authenticator: authn,
			STSBroker:     broker,
			AuditEmitter:  emitter,
		})
		if err != nil {
			t.Fatalf("NewPipeline: %v", err)
		}
		defer pipeline.Telemetry.Shutdown(context.Background())

		for _, ct := range []string{"application/x-www-form-urlencoded", ""} {
			req := httptest.NewRequest(
				http.MethodPost,
				"http://127.0.0.1:8080/?Action=AssumeRoleWithWebIdentity&Version=2011-06-15",
				strings.NewReader("Action=GetSessionToken&Version=2011-06-15"),
			)
			if ct != "" {
				req.Header.Set("Content-Type", ct)
			}
			req.Header.Set(auth.HeaderBridgeActorToken, "forged.invalid.jwt")
			rec := httptest.NewRecorder()
			pipeline.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("ct=%q: status = %d, want 400 (body=%s)", ct, rec.Code, rec.Body.String())
			}
			if strings.Contains(rec.Body.String(), "ASIA") || strings.Contains(rec.Body.String(), "<Credentials>") {
				t.Fatalf("ct=%q: credentials were minted on smuggled request! body=%s", ct, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), "MalformedQueryString") {
				t.Fatalf("ct=%q: expected MalformedQueryString in body=%s", ct, rec.Body.String())
			}
		}

		recs := sink.Records()
		if len(recs) != 2 {
			t.Fatalf("L4 DENY records = %d, want 2 (%+v)", len(recs), recs)
		}
		for i, r := range recs {
			if r.Decision != audit.DecisionDeny || r.ErrorCode != "MalformedQueryString" {
				t.Errorf("record[%d] = %+v, want Decision=DENY ErrorCode=MalformedQueryString", i, r)
			}
		}
	})

	// --- Scenario B: FEDERATED_PRINCIPAL smuggled AssumeRole & GetCallerIdentity + valid identical control ---
	t.Run("FederatedPrincipal_SmuggledAssumeRoleAndGetCallerIdentity_PlusControl", func(t *testing.T) {
		sink := audit.NewMemorySink()
		emitter, err := audit.NewEmitter(audit.Config{
			Profile: audit.ProfileMinimal,
			Sink:    sink,
		})
		if err != nil {
			t.Fatalf("NewEmitter: %v", err)
		}
		authn, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
			Mode:           auth.AuthModeFederatedPrincipal,
			AccountID:      "123456789012",
			JWKSVerifier:   fix.verifier,
			TokenExchanger: fix.exchanger,
			Sealer:         fix.sealer,
		})
		if err != nil {
			t.Fatalf("NewAuthenticator: %v", err)
		}
		broker, err := auth.NewSTSBroker(auth.STSBrokerConfig{
			Mode:           auth.AuthModeFederatedPrincipal,
			AccountID:      "123456789012",
			Sealer:         fix.sealer,
			JWKSVerifier:   fix.verifier,
			TokenExchanger: fix.exchanger,
			Authenticator:  authn,
		})
		if err != nil {
			t.Fatalf("NewSTSBroker: %v", err)
		}
		pipeline, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
			Config: bridgecore.Config{
				BridgeName: "sts-smuggle-federated",
				ListenAddr: "127.0.0.1:0",
				AuthMode:   auth.AuthModeFederatedPrincipal,
				Audit:      audit.Config{Profile: audit.ProfileMinimal},
			},
			Authenticator: authn,
			STSBroker:     broker,
			AuditEmitter:  emitter,
		})
		if err != nil {
			t.Fatalf("NewPipeline: %v", err)
		}
		defer pipeline.Telemetry.Shutdown(context.Background())

		// Mint valid STS session via legitimate AssumeRoleWithWebIdentity first.
		validJWT := fix.signRS256(t, "alice@corp.example", "oid-alice", "tid-corp", now.Add(time.Hour))
		arwiForm := url.Values{
			"Action":           {"AssumeRoleWithWebIdentity"},
			"Version":          {"2011-06-15"},
			"RoleArn":          {"arn:aws:iam::123456789012:role/Orders"},
			"RoleSessionName":  {"alice-session"},
			"WebIdentityToken": {validJWT},
		}.Encode()
		arwiReq := httptest.NewRequest(http.MethodPost, "http://sts.local/", strings.NewReader(arwiForm))
		arwiReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		arwiRec := httptest.NewRecorder()
		pipeline.ServeHTTP(arwiRec, arwiReq)
		if arwiRec.Code != http.StatusOK {
			t.Fatalf("seed ARWI failed: status=%d body=%s", arwiRec.Code, arwiRec.Body.String())
		}
		var arwiResp struct {
			Result struct {
				Credentials struct {
					AccessKeyId     string `xml:"AccessKeyId"`
					SecretAccessKey string `xml:"SecretAccessKey"`
					SessionToken    string `xml:"SessionToken"`
				} `xml:"Credentials"`
			} `xml:"AssumeRoleWithWebIdentityResult"`
		}
		if err := xml.Unmarshal(arwiRec.Body.Bytes(), &arwiResp); err != nil {
			t.Fatalf("unmarshal ARWI resp: %v", err)
		}
		creds := arwiResp.Result.Credentials

		// 1. Valid SigV4-signed smuggled AssumeRole in POST body with ?Action=AssumeRoleWithWebIdentity -> 400 + zero credentials + L4 DENY!
		assumeBody := []byte(url.Values{
			"Action":          {"AssumeRole"},
			"Version":         {"2011-06-15"},
			"RoleArn":         {"arn:aws:iam::123456789012:role/Admin"},
			"RoleSessionName": {"escalate"},
		}.Encode())
		smuggleAssume := httptest.NewRequest(
			http.MethodPost,
			"http://sts.local/?Action=AssumeRoleWithWebIdentity&Version=2011-06-15",
			bytes.NewReader(assumeBody),
		)
		smuggleAssume.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		auth.SignAWSV4Request(smuggleAssume, assumeBody, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, "us-east-1", "sts", now)
		recAssume := httptest.NewRecorder()
		pipeline.ServeHTTP(recAssume, smuggleAssume)
		if recAssume.Code != http.StatusBadRequest || strings.Contains(recAssume.Body.String(), "ASIA") || strings.Contains(recAssume.Body.String(), "<AssumeRoleResponse") {
			t.Fatalf("smuggled AssumeRole: status=%d body=%s, want 400 without credentials", recAssume.Code, recAssume.Body.String())
		}

		// 2. Smuggled GetCallerIdentity in POST body with ?Action=AssumeRoleWithWebIdentity -> 400 + L4 DENY!
		gciBody := []byte("Action=GetCallerIdentity&Version=2011-06-15")
		smuggleGCI := httptest.NewRequest(
			http.MethodPost,
			"http://sts.local/?Action=AssumeRoleWithWebIdentity&Version=2011-06-15",
			bytes.NewReader(gciBody),
		)
		smuggleGCI.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		auth.SignAWSV4Request(smuggleGCI, gciBody, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, "us-east-1", "sts", now)
		recGCI := httptest.NewRecorder()
		pipeline.ServeHTTP(recGCI, smuggleGCI)
		if recGCI.Code != http.StatusBadRequest || strings.Contains(recGCI.Body.String(), "<GetCallerIdentityResponse") {
			t.Fatalf("smuggled GetCallerIdentity: status=%d body=%s, want 400", recGCI.Code, recGCI.Body.String())
		}

		// Verify BOTH smuggled attempts produced L4 DENY records under AUDIT_PROFILE=minimal!
		denyCount := 0
		for _, r := range sink.Records() {
			if r.Decision == audit.DecisionDeny && r.ErrorCode == "MalformedQueryString" {
				denyCount++
			}
		}
		if denyCount != 2 {
			t.Fatalf("L4 DENY MalformedQueryString count = %d, want 2 (records=%+v)", denyCount, sink.Records())
		}

		// 3. Control: identical query + form Action=GetCallerIdentity&Version=2011-06-15 with valid SigV4 MUST succeed (200 OK)!
		ctrlReq := httptest.NewRequest(
			http.MethodPost,
			"http://sts.local/?Action=GetCallerIdentity&Version=2011-06-15",
			bytes.NewReader(gciBody),
		)
		ctrlReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		auth.SignAWSV4Request(ctrlReq, gciBody, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, "us-east-1", "sts", now)
		ctrlRec := httptest.NewRecorder()
		pipeline.ServeHTTP(ctrlRec, ctrlReq)
		if ctrlRec.Code != http.StatusOK || !strings.Contains(ctrlRec.Body.String(), "<GetCallerIdentityResponse") {
			t.Fatalf("control identical query+form GetCallerIdentity: status=%d body=%s, want 200 OK", ctrlRec.Code, ctrlRec.Body.String())
		}
	})
}
