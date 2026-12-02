package observe

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func TestConfigFromLookupAndValidation(t *testing.T) {
	cfg, err := ConfigFromLookup(nil)
	if err != nil {
		t.Fatalf("ConfigFromLookup(nil): %v", err)
	}
	if cfg.Mode != ModeOff || cfg.SampleRate != DefaultSampleRate || cfg.FlushInterval != DefaultFlushInterval || !cfg.AlwaysCaptureErrors {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}

	env := map[string]string{
		EnvObserveMode:                "RECORD_SANITIZED",
		EnvObserveOut:                 "/tmp/obs.ndjson",
		EnvObserveSampleRate:          "0.25",
		EnvObserveAlwaysCaptureErrors: "false",
	}
	cfg, err = ConfigFromLookup(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
	if err != nil {
		t.Fatalf("ConfigFromLookup(custom): %v", err)
	}
	if cfg.Mode != ModeRecordSanitized || cfg.OutPath != "/tmp/obs.ndjson" || cfg.SampleRate != 0.25 || cfg.AlwaysCaptureErrors {
		t.Fatalf("unexpected custom config: %+v", cfg)
	}

	envErrMode := map[string]string{EnvObserveMode: "record_errors"}
	cfgErr, err := ConfigFromLookup(func(k string) (string, bool) { v, ok := envErrMode[k]; return v, ok })
	if err != nil {
		t.Fatalf("ConfigFromLookup(record_errors): %v", err)
	}
	if cfgErr.Mode != ModeRecordErrors || !cfgErr.AlwaysCaptureErrors {
		t.Fatalf("unexpected record_errors config: %+v", cfgErr)
	}

	for _, bad := range []map[string]string{
		{EnvObserveMode: "full_dump"},
		{EnvObserveSampleRate: "-0.1"},
		{EnvObserveSampleRate: "1.5"},
		{EnvObserveSampleRate: "NaN"},
		{EnvObserveAlwaysCaptureErrors: "notabool"},
	} {
		if _, err := ConfigFromLookup(func(k string) (string, bool) { v, ok := bad[k]; return v, ok }); err == nil {
			t.Errorf("expected error for bad config %+v", bad)
		}
	}
}

func TestSkeletonizeDynamoDBAndCosmosSQLZeroPII(t *testing.T) {
	ddbBody := []byte(`{
		"TableName": "SecretCustomerTable",
		"KeyConditionExpression": "tenant_id = :t AND begins_with(sort_key, :pfx)",
		"FilterExpression": "#status = :st AND contains(email_addr, 'corp.example.com') AND age >= 21",
		"UpdateExpression": "SET #items = list_append(#items, :newItem), retries = if_not_exists(retries, :zero) + :one",
		"ExpressionAttributeNames": {"#status": "accountStatus", "#items": "secretItems"},
		"ExpressionAttributeValues": {":t": {"S": "tenant-999"}, ":st": {"S": "ACTIVE"}}
	}`)
	hdrs := http.Header{
		"Authorization": []string{"AWS4-HMAC-SHA256 Credential=AKIA123/20261129/us-east-1/dynamodb/aws4_request"},
		"X-Amz-Target":  []string{"DynamoDB_20120810.Query"},
		"Content-Type":  []string{"application/x-amz-json-1.0"},
	}
	skels, hdrKeys := SkeletonizeDynamoDB("dynamodb.Query", ddbBody, hdrs)
	joined := strings.Join(skels, "\n")
	for _, forbidden := range []string{
		"SecretCustomerTable", "tenant_id", "sort_key", "email_addr",
		"corp.example.com", "accountStatus", "secretItems", "tenant-999", "ACTIVE", "21", "AKIA123",
	} {
		if strings.Contains(joined, forbidden) {
			t.Errorf("DDB skeleton leaked %q in:\n%s", forbidden, joined)
		}
	}
	if !strings.Contains(joined, "SET #attr = list_append(#attr, :val), #attr = if_not_exists(#attr, :val) + :val") {
		t.Errorf("unexpected UpdateExpression skeleton:\n%s", joined)
	}
	if !strings.Contains(joined, "begins_with(#attr, :val)") || !strings.Contains(joined, "contains(#attr, '?')") {
		t.Errorf("unexpected KeyCondition/Filter skeleton:\n%s", joined)
	}
	if strings.Join(hdrKeys, ",") != "authorization,content-type,x-amz-target" {
		t.Errorf("unexpected header keys: %v", hdrKeys)
	}

	cosmosBody := []byte(`{"query":"SELECT VALUE COUNT(1) FROM users c WHERE c.ssn = '123-45-6789' AND ST_DISTANCE(c.location, @pt) < 500 AND ARRAY_CONTAINS(c.tags, 'a') AND STARTSWITH(c.name, 'x') AND udf.secretCheck(c.pin) = true"}`)
	sqlSkel := SkeletonizeCosmosSQL(cosmosBody)
	for _, forbidden := range []string{"users", "ssn", "123-45-6789", "location", "@pt", "500", "secretCheck", "pin", "tags", "name"} {
		if strings.Contains(sqlSkel, forbidden) {
			t.Errorf("Cosmos SQL skeleton leaked %q in %q", forbidden, sqlSkel)
		}
	}
	if !strings.Contains(sqlSkel, "SELECT VALUE COUNT(0) FROM #root") ||
		!strings.Contains(sqlSkel, "ST_DISTANCE(#ident, @p) < 0") ||
		!strings.Contains(sqlSkel, "ARRAY_CONTAINS(#ident, '?')") ||
		!strings.Contains(sqlSkel, "STARTSWITH(#ident, '?')") ||
		!strings.Contains(sqlSkel, "udf.#fn(#ident)") {
		t.Errorf("unexpected Cosmos SQL skeleton: %q", sqlSkel)
	}

	// Non-allowlisted single-part function calls (including arbitrary ST_* tokens) MUST redact to #fn.
	for _, tc := range []struct {
		in        string
		forbidden string
		want      string
	}{
		{"AKIAIOSFODNN7EXAMPLE(1)", "AKIAIOSFODNN7EXAMPLE", "#fn(0)"},
		{"ST_SECRET_KEY(1)", "ST_SECRET_KEY", "#fn(0)"},
		{"SELECT TOTALLY_UNKNOWN_FN(c.x) FROM c", "TOTALLY_UNKNOWN_FN", "SELECT #fn(#ident) FROM #root"},
		{"SELECT SUM(c.v) OVER (PARTITION BY c.pk) FROM c", "OVER", "SELECT SUM(#ident) OVER (PARTITION BY #ident) FROM #root"},
	} {
		got := SkeletonizeCosmosSQLString(tc.in)
		if tc.forbidden != "OVER" && strings.Contains(got, tc.forbidden) {
			t.Errorf("SkeletonizeCosmosSQLString(%q) leaked %q in %q", tc.in, tc.forbidden, got)
		}
		if got != tc.want {
			t.Errorf("SkeletonizeCosmosSQLString(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	// PartiQL Statement with unknown call in DynamoDB MUST also redact to #fn.
	pqlBody := []byte(`{"Statement":"SELECT * FROM \"SecretOrders\" WHERE PK = ? AND AKIA_SECRET_FN(secretCol) = 1"}`)
	pqlSkels, _ := SkeletonizeDynamoDB("dynamodb.ExecuteStatement", pqlBody, nil)
	pqlJoined := strings.Join(pqlSkels, "\n")
	for _, forbidden := range []string{"SecretOrders", "PK", "AKIA_SECRET_FN", "secretCol"} {
		if strings.Contains(pqlJoined, forbidden) {
			t.Errorf("PartiQL skeleton leaked %q in %q", forbidden, pqlJoined)
		}
	}
	if !strings.Contains(pqlJoined, "Statement:SELECT * FROM '?' WHERE #ident = ? AND #fn(#ident) = 0") {
		t.Errorf("unexpected PartiQL skeleton: %q", pqlJoined)
	}
}

func TestSanitizeCaptureRedactsAllSecretsAndScalars(t *testing.T) {
	kmsPlaintext := base64.StdEncoding.EncodeToString([]byte("super-secret-kms-key-material"))
	secretBinary := base64.StdEncoding.EncodeToString([]byte("binary-db-password-123"))

	pair := RawPair{
		Timestamp: time.Date(2026, 11, 29, 22, 0, 0, 0, time.UTC),
		BridgeID:  "secrets-config-kms",
		SourceOp:  "kms.Encrypt",
		Method:    http.MethodPost,
		Path:      "/123456789012/secret-bucket/my-secret-object",
		Query:     "Action=AssumeRole&sig=SuperSecretSig123456&custom=secretQueryVal",
		RequestHeaders: http.Header{
			"Authorization":         []string{"AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20261129/us-east-1/kms/aws4_request, Signature=abcdef"},
			"X-Amz-Security-Token":  []string{"FwoGZXIvYXdzEBYaSECRETTOKEN"},
			"X-Amz-Target":          []string{"TrentService.Encrypt"},
			"X-Ms-Copy-Source":      []string{"https://acct.blob.core.windows.net/c/b?sv=2023-11-03&sig=MyTopSecretSAS999"},
			"X-Custom-User-Header":  []string{"CustomSecretHeaderValue"},
			"Content-Type":          []string{"application/x-amz-json-1.1"},
			"X-Bridge-Error-Origin": []string{"bridge-validation"},
		},
		RequestBody: []byte(`{
			"KeyId": "arn:aws:kms:us-east-1:123456789012:key/my-key-id",
			"Plaintext": "` + kmsPlaintext + `",
			"CiphertextBlob": "` + kmsPlaintext + `",
			"SecretString": "db-password-hunter2",
			"SecretBinary": "` + secretBinary + `",
			"Item": {
				"userEmail": {"S": "alice@secretcorp.com"},
				"ssnNumber": {"N": "987654321"}
			}
		}`),
		StatusCode: http.StatusOK,
		ResponseHeaders: http.Header{
			"Content-Type":     []string{"application/x-amz-json-1.1"},
			"X-Amzn-RequestId": []string{"req-1234"},
		},
		ResponseBody: []byte(`{"CiphertextBlob":"` + kmsPlaintext + `","KeyId":"arn:aws:kms:us-east-1:123456789012:key/my-key-id"}`),
	}

	rec, err := SanitizeCapture(pair)
	if err != nil {
		t.Fatalf("SanitizeCapture: %v", err)
	}
	if rec.Schema != CaptureSchemaV1 {
		t.Fatalf("Schema = %q, want %q", rec.Schema, CaptureSchemaV1)
	}
	rawJSON, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	out := string(rawJSON)

	forbidden := []string{
		"AKIAIOSFODNN7EXAMPLE",
		"FwoGZXIvYXdzEBYaSECRETTOKEN",
		"MyTopSecretSAS999",
		"SuperSecretSig123456",
		"secretQueryVal",
		"CustomSecretHeaderValue",
		"123456789012",
		"my-secret-object",
		"secret-bucket",
		kmsPlaintext,
		"db-password-hunter2",
		secretBinary,
		"alice@secretcorp.com",
		"987654321",
		"userEmail",
		"ssnNumber",
	}
	for _, f := range forbidden {
		if strings.Contains(out, f) {
			t.Errorf("SanitizeCapture leaked %q in:\n%s", f, out)
		}
	}

	if rec.RequestHeaders["authorization"][0] != "<REDACTED_SIGV4>" {
		t.Errorf("authorization header = %v", rec.RequestHeaders["authorization"])
	}
	if rec.RequestHeaders["x-amz-security-token"][0] != "<REDACTED_STS_TOKEN>" {
		t.Errorf("sts token header = %v", rec.RequestHeaders["x-amz-security-token"])
	}
	if !strings.Contains(rec.RequestHeaders["x-ms-copy-source"][0], "%3CREDACTED_SAS%3E") &&
		!strings.Contains(rec.RequestHeaders["x-ms-copy-source"][0], "<REDACTED_SAS>") {
		t.Errorf("x-ms-copy-source did not redact sig: %v", rec.RequestHeaders["x-ms-copy-source"])
	}
	if strings.Contains(rec.RequestHeaders["x-ms-copy-source"][0], "sig=") {
		t.Errorf("x-ms-copy-source leaked sig param key: %v", rec.RequestHeaders["x-ms-copy-source"])
	}
	if !strings.Contains(rec.Query, "Action=AssumeRole") {
		t.Errorf("expected allowlisted Action=AssumeRole in query, got %q", rec.Query)
	}
	if strings.Contains(rec.Query, "sig=") || strings.Contains(rec.Query, "custom=") {
		t.Errorf("non-allowlisted query keys leaked in %q", rec.Query)
	}
	if rec.RequestHeaders["x-amz-target"][0] != "TrentService.Encrypt" {
		t.Errorf("safe wire header x-amz-target mutated: %v", rec.RequestHeaders["x-amz-target"])
	}

	// Deterministic output check
	rec2, err := SanitizeCapture(pair)
	if err != nil {
		t.Fatalf("SanitizeCapture 2: %v", err)
	}
	rawJSON2, _ := json.Marshal(rec2)
	if string(rawJSON2) != out {
		t.Errorf("SanitizeCapture is not deterministic:\n%s\nvs\n%s", out, string(rawJSON2))
	}
}

func TestRecorderPassiveAndSanitizedFlushAndFileOut(t *testing.T) {
	// 1. ModeOff returns nil recorder.
	offRec, err := NewRecorder(DefaultConfig(), "aws-dynamodb")
	if err != nil || offRec != nil {
		t.Fatalf("expected nil recorder for ModeOff, got (%v, %v)", offRec, err)
	}

	// 2. Passive mode aggregates and flushes on Close.
	var passiveBuf syncBuffer
	rec, err := NewRecorderWithWriter(Config{
		Mode:          ModePassive,
		FlushInterval: 50 * time.Millisecond,
	}, "aws-dynamodb", &passiveBuf)
	if err != nil {
		t.Fatalf("NewRecorderWithWriter(passive): %v", err)
	}

	for i := 0; i < 3; i++ {
		rec.Observe(RawPair{
			SourceOp:        "dynamodb.Query",
			Method:          http.MethodPost,
			RequestHeaders:  http.Header{"X-Amz-Target": []string{"DynamoDB_20120810.Query"}},
			RequestBody:     []byte(`{"TableName":"Orders","FilterExpression":"customer_id = :c"}`),
			StatusCode:      http.StatusBadRequest,
			SemanticGuard:   "ddb.gsi_consistent_read",
			UnmappedFeature: "",
		})
	}
	if err := rec.Close(context.Background()); err != nil {
		t.Fatalf("rec.Close: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(passiveBuf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected 1 aggregated summary line, got %d (%q)", len(lines), passiveBuf.String())
	}
	var summary SummaryRecord
	if err := json.Unmarshal([]byte(lines[0]), &summary); err != nil {
		t.Fatalf("unmarshal summary: %v", err)
	}
	if summary.Schema != SummarySchemaV1 || summary.Count != 3 || summary.StatusClass != "4xx" || summary.SemanticGuard != "ddb.gsi_consistent_read" {
		t.Fatalf("unexpected summary: %+v", summary)
	}
	if strings.Contains(lines[0], "Orders") || strings.Contains(lines[0], "customer_id") {
		t.Fatalf("passive summary leaked PII: %s", lines[0])
	}

	// 3. RecordSanitized file output & 0600 permissions + non-blocking drop under RingCapacity=1.
	outPath := filepath.Join(t.TempDir(), "capture.ndjson")
	capRec, err := NewRecorder(Config{
		Mode:         ModeRecordSanitized,
		OutPath:      outPath,
		SampleRate:   1.0,
		RingCapacity: 4,
	}, "azure-cosmos-nosql")
	if err != nil {
		t.Fatalf("NewRecorder(record_sanitized): %v", err)
	}
	capRec.Observe(RawPair{
		SourceOp:    "cosmos.QueryItems",
		Method:      http.MethodPost,
		Path:        "/dbs/mydb/colls/mycoll/docs",
		RequestBody: []byte(`{"query":"SELECT * FROM c WHERE c.secret = 'top-secret-value'"}`),
		StatusCode:  http.StatusOK,
	})
	if err := capRec.Close(context.Background()); err != nil {
		t.Fatalf("capRec.Close: %v", err)
	}
	info, err := os.Stat(outPath)
	if err != nil {
		t.Fatalf("os.Stat(%s): %v", outPath, err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("capture file perm = %o, want 0600", info.Mode().Perm())
	}
	data, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("os.ReadFile: %v", err)
	}
	if strings.Contains(string(data), "top-secret-value") || !strings.Contains(string(data), CaptureSchemaV1) {
		t.Fatalf("unexpected capture file contents: %s", string(data))
	}
}

func TestSanitizeCaptureDynamoDBAttributeValuesAndUserMapKeys(t *testing.T) {
	rawBin := base64.StdEncoding.EncodeToString([]byte("secret-binary-payload"))
	pair := RawPair{
		Timestamp: time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC),
		BridgeID:  "aws-dynamodb",
		SourceOp:  "dynamodb.PutItem",
		Method:    http.MethodPost,
		Path:      "/",
		RequestHeaders: http.Header{
			"Content-Type": []string{"application/x-amz-json-1.0"},
			"X-Amz-Target": []string{"DynamoDB_20120810.PutItem"},
		},
		RequestBody: []byte(`{
			"TableName": "SecretOrders",
			"ConditionExpression": "attribute_not_exists(id) AND #st = :expected",
			"ExpressionAttributeNames": {"#st": "status"},
			"ExpressionAttributeValues": {":expected": {"S": "PENDING_SECRET"}},
			"Item": {
				"id": {"S": "order-secret-1"},
				"code": {"S": "DDB_USER_SECRET_123"},
				"__type": {"S": "DDB_TYPE_SECRET_456"},
				"status": {"S": "ACTIVE_SECRET"},
				"name": {"S": "Alice Secret"},
				"value": {"N": "12345"},
				"flag": {"BOOL": true},
				"empty": {"NULL": true},
				"bin": {"B": "` + rawBin + `"},
				"tags": {"SS": ["secretTagA", "secretTagB"]},
				"nums": {"NS": ["1010101", "2020202.5"]},
				"bins": {"BS": ["` + rawBin + `"]},
				"nested": {
					"M": {
						"code": {"S": "INNER_CODE_SECRET"},
						"status": {"N": "987"},
						"arr": {
							"L": [
								{"S": "list-secret-0"},
								{"M": {"id": {"S": "deep-id-secret"}, "value": {"N": "55"}}}
							]
						}
					}
				}
			},
			"RequestItems": {
				"SecretOrdersTable": {
					"Keys": [{"id": {"S": "key-secret-9"}, "code": {"S": "key-code-secret"}}]
				}
			},
			"MessageAttributes": {
				"code": {"DataType": "String", "StringValue": "msg-secret-1"},
				"secretAttr": {"DataType": "Binary", "BinaryValue": "` + rawBin + `", "StringListValues": ["slv-secret"], "BinaryListValues": ["` + rawBin + `"]}
			},
			"EncryptionContext": {
				"code": "ctx-secret-1",
				"tenant": "ctx-tenant-secret"
			}
		}`),
		StatusCode: http.StatusOK,
		ResponseHeaders: http.Header{
			"Content-Type": []string{"application/x-amz-json-1.0"},
		},
		ResponseBody: []byte(`{
			"Attributes": {"id": {"S": "old-id-secret"}, "code": {"S": "old-code-secret"}},
			"Responses": {
				"SecretOrdersTable": [{"id": {"S": "resp-id-secret"}, "status": {"S": "resp-status-secret"}}]
			}
		}`),
	}

	rec, err := SanitizeCapture(pair)
	if err != nil {
		t.Fatalf("SanitizeCapture: %v", err)
	}

	for _, forbidden := range []string{
		"SecretOrders", "PENDING_SECRET", "order-secret-1", "DDB_USER_SECRET_123",
		"DDB_TYPE_SECRET_456", "ACTIVE_SECRET", "Alice Secret", "12345", rawBin,
		"secretTagA", "secretTagB", "1010101", "2020202.5", "INNER_CODE_SECRET", "987",
		"list-secret-0", "deep-id-secret", "SecretOrdersTable", "key-secret-9",
		"key-code-secret", "msg-secret-1", "secretAttr", "slv-secret",
		"ctx-secret-1", "ctx-tenant-secret", "old-id-secret", "old-code-secret",
		"resp-id-secret", "resp-status-secret",
	} {
		if strings.Contains(rec.RequestBody, forbidden) || strings.Contains(rec.ResponseBody, forbidden) {
			t.Errorf("leaked %q:\nreq=%s\nresp=%s", forbidden, rec.RequestBody, rec.ResponseBody)
		}
	}

	var reqMap map[string]any
	if err := json.Unmarshal([]byte(rec.RequestBody), &reqMap); err != nil {
		t.Fatalf("unmarshal reqBody: %v", err)
	}

	// Verify Item keys are all sanitized (none match id/code/__type/status/name/value/nested/etc.)
	item, ok := reqMap["Item"].(map[string]any)
	if !ok || len(item) != 13 {
		t.Fatalf("expected 13 sanitized Item keys, got %#v", reqMap["Item"])
	}
	validAVTags := map[string]bool{
		"S": true, "N": true, "B": true, "BOOL": true, "NULL": true,
		"M": true, "L": true, "SS": true, "NS": true, "BS": true,
	}
	var checkAttrVal func(av any)
	checkAttrVal = func(av any) {
		m, ok := av.(map[string]any)
		if !ok || len(m) != 1 {
			t.Fatalf("expected 1-key AttributeValue map, got %#v", av)
		}
		for tag, val := range m {
			if !validAVTags[tag] {
				t.Fatalf("AttributeValue tag corrupted to %q in %#v", tag, m)
			}
			switch tag {
			case "B":
				if _, err := base64.StdEncoding.DecodeString(val.(string)); err != nil {
					t.Fatalf("invalid base64 in B: %v", err)
				}
			case "BS":
				for _, elem := range val.([]any) {
					if _, err := base64.StdEncoding.DecodeString(elem.(string)); err != nil {
						t.Fatalf("invalid base64 in BS: %v", err)
					}
				}
			case "NS":
				for _, elem := range val.([]any) {
					s := elem.(string)
					if strings.HasPrefix(s, "str_") {
						t.Fatalf("NS element must remain numeric, got %q", s)
					}
				}
			case "M":
				inner := val.(map[string]any)
				for innerKey, innerVal := range inner {
					if !strings.HasPrefix(innerKey, "key_len") {
						t.Fatalf("nested M key %q was not sanitized", innerKey)
					}
					checkAttrVal(innerVal)
				}
			case "L":
				for _, elem := range val.([]any) {
					checkAttrVal(elem)
				}
			}
		}
	}
	for attrKey, attrVal := range item {
		if !strings.HasPrefix(attrKey, "key_len") {
			t.Fatalf("Item attribute key %q was not sanitized", attrKey)
		}
		checkAttrVal(attrVal)
	}

	// Verify SQS MessageAttributes preserve DataType/StringValue/BinaryValue/StringListValues/BinaryListValues
	// while sanitizing attribute names ("code", "secretAttr").
	msgAttrs := reqMap["MessageAttributes"].(map[string]any)
	for maKey, maVal := range msgAttrs {
		if !strings.HasPrefix(maKey, "key_len") {
			t.Fatalf("MessageAttributes key %q was not sanitized", maKey)
		}
		m := maVal.(map[string]any)
		if _, ok := m["DataType"]; !ok {
			t.Fatalf("DataType tag missing in %#v", m)
		}
		if bv, ok := m["BinaryValue"].(string); ok {
			if _, err := base64.StdEncoding.DecodeString(bv); err != nil {
				t.Fatalf("BinaryValue is not valid base64: %v", err)
			}
		}
	}

	// Verify EncryptionContext sanitizes user keys like "code".
	encCtx := reqMap["EncryptionContext"].(map[string]any)
	for ek := range encCtx {
		if !strings.HasPrefix(ek, "key_len") {
			t.Fatalf("EncryptionContext key %q was not sanitized", ek)
		}
	}

	// Verify RequestItems table name sanitized while structural "Keys" preserved.
	reqItems := reqMap["RequestItems"].(map[string]any)
	for tblKey, tblVal := range reqItems {
		if !strings.HasPrefix(tblKey, "key_len") {
			t.Fatalf("RequestItems table key %q was not sanitized", tblKey)
		}
		tblMap := tblVal.(map[string]any)
		keysSlice := tblMap["Keys"].([]any)
		for kAttr := range keysSlice[0].(map[string]any) {
			if !strings.HasPrefix(kAttr, "key_len") {
				t.Fatalf("RequestItems.Keys attr %q was not sanitized", kAttr)
			}
		}
	}

	// Verify ResponseBody Responses.<tableName> table name & inner Item keys sanitized.
	var respMap map[string]any
	if err := json.Unmarshal([]byte(rec.ResponseBody), &respMap); err != nil {
		t.Fatalf("unmarshal respBody: %v", err)
	}
	resps := respMap["Responses"].(map[string]any)
	for tblKey, tblItems := range resps {
		if !strings.HasPrefix(tblKey, "key_len") {
			t.Fatalf("Responses table key %q was not sanitized", tblKey)
		}
		firstItem := tblItems.([]any)[0].(map[string]any)
		for kAttr, vAttr := range firstItem {
			if !strings.HasPrefix(kAttr, "key_len") {
				t.Fatalf("Responses item key %q was not sanitized", kAttr)
			}
			checkAttrVal(vAttr)
		}
	}
}

func TestSanitizeCaptureErrorCodeEnvelopeOnly(t *testing.T) {
	// 1. Request body and 200/201 response MUST redact code/Code/__type scalars.
	reqAnd200 := RawPair{
		BridgeID: "azure-cosmos-nosql",
		SourceOp: "cosmos.CreateDocument",
		Method:   http.MethodPost,
		Path:     "/dbs/db1/colls/c1/docs",
		RequestHeaders: http.Header{
			"Content-Type": []string{"application/json"},
		},
		RequestBody: []byte(`{"id":"doc-1","code":"USER_SECRET_PIN_987654","Code":"REQ_CODE_SECRET","__type":"REQ_TYPE_SECRET"}`),
		StatusCode:  http.StatusCreated,
		ResponseHeaders: http.Header{
			"Content-Type": []string{"application/json"},
		},
		ResponseBody: []byte(`{"id":"doc-1","code":"USER_SECRET_PIN_987654","Code":"RESP_CODE_SECRET","__type":"RESP_TYPE_SECRET"}`),
	}
	rec201, err := SanitizeCapture(reqAnd200)
	if err != nil {
		t.Fatalf("SanitizeCapture(201): %v", err)
	}
	for _, secret := range []string{"USER_SECRET_PIN_987654", "REQ_CODE_SECRET", "REQ_TYPE_SECRET", "RESP_CODE_SECRET", "RESP_TYPE_SECRET"} {
		if strings.Contains(rec201.RequestBody, secret) || strings.Contains(rec201.ResponseBody, secret) {
			t.Fatalf("201 capture leaked %q:\nreq=%s\nresp=%s", secret, rec201.RequestBody, rec201.ResponseBody)
		}
	}

	// 2. 400 response MUST STILL redact request body & Item/user-map code/__type,
	// while preserving top-level error envelope __type/code/Code.
	errPair := RawPair{
		BridgeID: "aws-dynamodb",
		SourceOp: "dynamodb.TransactWriteItems",
		Method:   http.MethodPost,
		Path:     "/",
		RequestHeaders: http.Header{
			"Content-Type": []string{"application/x-amz-json-1.0"},
		},
		RequestBody: []byte(`{"code":"REQ_ERR_BYPASS_SECRET","__type":"REQ_TYPE_BYPASS_SECRET"}`),
		StatusCode:  http.StatusBadRequest,
		ResponseHeaders: http.Header{
			"Content-Type": []string{"application/x-amz-json-1.0"},
		},
		ResponseBody: []byte(`{
			"__type": "com.amazonaws.dynamodb.v20120810#TransactionCanceledException",
			"code": "TransactionCanceledException",
			"CancellationReasons": [
				{
					"Code": "ConditionalCheckFailed",
					"Message": "secret message text",
					"Item": {"code": {"S": "DDB_ITEM_SECRET"}, "__type": {"S": "DDB_ITEM_TYPE_SECRET"}}
				}
			],
			"userPayload": {"code": "NESTED_USER_SECRET"}
		}`),
	}
	rec400, err := SanitizeCapture(errPair)
	if err != nil {
		t.Fatalf("SanitizeCapture(400): %v", err)
	}
	for _, secret := range []string{
		"REQ_ERR_BYPASS_SECRET", "REQ_TYPE_BYPASS_SECRET",
		"DDB_ITEM_SECRET", "DDB_ITEM_TYPE_SECRET",
		"NESTED_USER_SECRET", "secret message text", "userPayload",
	} {
		if strings.Contains(rec400.RequestBody, secret) || strings.Contains(rec400.ResponseBody, secret) {
			t.Fatalf("400 capture leaked %q:\nreq=%s\nresp=%s", secret, rec400.RequestBody, rec400.ResponseBody)
		}
	}
	for _, expected := range []string{
		"com.amazonaws.dynamodb.v20120810#TransactionCanceledException",
		"TransactionCanceledException",
		"ConditionalCheckFailed",
	} {
		if !strings.Contains(rec400.ResponseBody, expected) {
			t.Fatalf("400 response did not preserve error envelope code %q in %s", expected, rec400.ResponseBody)
		}
	}
}

func TestSanitizeCaptureQueryAndFormURLEncodedStrictAllowlist(t *testing.T) {
	// 1. Raw application/x-www-form-urlencoded payload without '=' (Challenger Bug 2)
	s3Form := RawPair{
		BridgeID: "aws-s3-advanced",
		SourceOp: "s3.PutObject",
		Method:   http.MethodPut,
		Path:     "/test-bucket/src.txt",
		Query:    "list-type=2&prefix=secret-dir&secret_ssn_12345=999-00-1111&sksig=SuperSecretSkSig&key=MyRawKey&X-Amz-Security-Token=StsTok&X-Amz-Signature=SigHex&api-version=2023-11-03",
		RequestHeaders: http.Header{
			"Content-Type": []string{"application/x-www-form-urlencoded"},
		},
		RequestBody: []byte("top-secret-s3-payload-xyz"),
		StatusCode:  http.StatusOK,
	}
	rec, err := SanitizeCapture(s3Form)
	if err != nil {
		t.Fatalf("SanitizeCapture(form): %v", err)
	}
	for _, forbidden := range []string{
		"top-secret-s3-payload-xyz",
		"secret-dir",
		"secret_ssn_12345",
		"999-00-1111",
		"SuperSecretSkSig",
		"sksig",
		"MyRawKey",
		"key=",
		"StsTok",
		"X-Amz-Security-Token",
		"SigHex",
		"X-Amz-Signature",
	} {
		if strings.Contains(rec.RequestBody, forbidden) || strings.Contains(rec.Query, forbidden) {
			t.Fatalf("leaked %q:\nquery=%s\nbody=%s", forbidden, rec.Query, rec.RequestBody)
		}
	}
	for _, allowlisted := range []string{"list-type=", "prefix=", "api-version=2023-11-03"} {
		if !strings.Contains(rec.Query, allowlisted) {
			t.Fatalf("expected allowlisted query key %q in %q", allowlisted, rec.Query)
		}
	}
	if !strings.HasPrefix(rec.RequestBody, "key_len25_") {
		t.Fatalf("expected raw form token sanitized via sanitizeKey, got %q", rec.RequestBody)
	}

	// 2. SQS/SNS form body with Action & QueueUrl allowlisted vs MessageBody redacted
	sqsForm := RawPair{
		BridgeID: "aws-sqs-sns",
		SourceOp: "sqs.SendMessage",
		Method:   http.MethodPost,
		Path:     "/",
		RequestHeaders: http.Header{
			"Content-Type": []string{"application/x-www-form-urlencoded"},
		},
		RequestBody: []byte("Action=SendMessage&Version=2012-11-05&QueueUrl=https%3A%2F%2Fsqs.us-east-1.amazonaws.com%2F123456789012%2Fsecret-q&MessageBody=top-secret-sqs-body"),
		StatusCode:  http.StatusOK,
	}
	recSQS, err := SanitizeCapture(sqsForm)
	if err != nil {
		t.Fatalf("SanitizeCapture(sqs form): %v", err)
	}
	for _, forbidden := range []string{"123456789012", "secret-q", "MessageBody", "top-secret-sqs-body"} {
		if strings.Contains(recSQS.RequestBody, forbidden) {
			t.Fatalf("SQS form leaked %q in %q", forbidden, recSQS.RequestBody)
		}
	}
	if !strings.Contains(recSQS.RequestBody, "Action=SendMessage") || !strings.Contains(recSQS.RequestBody, "QueueUrl=str_len") {
		t.Fatalf("expected Action and QueueUrl keys preserved in %q", recSQS.RequestBody)
	}
}

func TestRecorderPassiveBucketCap(t *testing.T) {
	var buf syncBuffer
	rec, err := NewRecorderWithWriter(Config{
		Mode:          ModePassive,
		FlushInterval: time.Hour,
	}, "aws-dynamodb", &buf)
	if err != nil {
		t.Fatalf("NewRecorderWithWriter: %v", err)
	}

	totalDistinct := maxPassiveBuckets + 50
	for i := 0; i < totalDistinct; i++ {
		rec.Observe(RawPair{
			SourceOp:   "op-" + strings.Repeat("x", i%10) + "-" + string(rune('a'+i%26)) + "-" + string(rune('0'+i/26%10)) + "-" + string(rune('0'+i/260%10)) + "-" + string(rune('0'+i/2600%10)),
			Method:     http.MethodPost,
			StatusCode: http.StatusOK,
		})
	}
	// Duplicate an already-recorded bucket; count must still increment without dropping.
	rec.Observe(RawPair{
		SourceOp:   "op--a-0-0-0",
		Method:     http.MethodPost,
		StatusCode: http.StatusOK,
	})

	if err := rec.Flush(context.Background()); err != nil {
		t.Fatalf("Flush 1: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != maxPassiveBuckets {
		t.Fatalf("flushed %d summary lines, want cap %d", len(lines), maxPassiveBuckets)
	}
	if rec.DroppedPassive() != 50 {
		t.Fatalf("DroppedPassive() = %d, want 50", rec.DroppedPassive())
	}

	// After Flush resets r.summaries, new buckets must be accepted again.
	rec.Observe(RawPair{
		SourceOp:   "post-flush-op",
		Method:     http.MethodGet,
		StatusCode: http.StatusOK,
	})
	if err := rec.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !strings.Contains(buf.String(), "post-flush-op") {
		t.Fatalf("expected post-flush-op after Flush reset")
	}
}

func TestSanitizeAndPassiveCosmosQueryFieldRedaction(t *testing.T) {
	payload := []byte(`{"id":"d1","pk":"p1","query":"AKIAIOSFODNN7EXAMPLE(1)","Statement":"TOP_LEVEL_STMT_SECRET(4)","nested":{"query":"NESTED_SECRET_TOKEN_XYZ(2)","Statement":"NESTED_STMT_SECRET(3)","FilterExpression":"SECRET_DDB_ATTR = :v"}}`)
	secrets := []string{
		"AKIAIOSFODNN7EXAMPLE",
		"TOP_LEVEL_STMT_SECRET",
		"NESTED_SECRET_TOKEN_XYZ",
		"NESTED_STMT_SECRET",
		"SECRET_DDB_ATTR",
	}

	// 1. SanitizeCapture on non-query Cosmos CreateDocument (201) MUST redact all tokens
	// and MUST NOT skeletonize nested user-map query/Statement/FilterExpression fields.
	createPair := RawPair{
		Timestamp: time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC),
		BridgeID:  "azure-cosmos-nosql",
		SourceOp:  "azure-cosmos.POST",
		Method:    http.MethodPost,
		Path:      "/dbs/db1/colls/c1/docs",
		RequestHeaders: http.Header{
			"Content-Type": []string{"application/json"},
		},
		RequestBody: payload,
		StatusCode:  http.StatusCreated,
		ResponseHeaders: http.Header{
			"Content-Type": []string{"application/json"},
		},
		ResponseBody: payload,
	}
	rec, err := SanitizeCapture(createPair)
	if err != nil {
		t.Fatalf("SanitizeCapture: %v", err)
	}
	for _, s := range secrets {
		if strings.Contains(rec.RequestBody, s) || strings.Contains(rec.ResponseBody, s) {
			t.Fatalf("CreateDocument capture leaked %q:\nreq=%s\nresp=%s", s, rec.RequestBody, rec.ResponseBody)
		}
	}
	var reqObj map[string]any
	if err := json.Unmarshal([]byte(rec.RequestBody), &reqObj); err != nil {
		t.Fatalf("unmarshal sanitized RequestBody: %v", err)
	}
	if reqObj["query"] != "#fn(0)" {
		t.Fatalf("top-level query = %v, want #fn(0)", reqObj["query"])
	}
	for k, v := range reqObj {
		if strings.HasPrefix(k, "key_len") {
			nested, ok := v.(map[string]any)
			if !ok {
				continue
			}
			for nk, nv := range nested {
				if !strings.HasPrefix(nk, "key_len") {
					t.Fatalf("nested key %q not sanitized", nk)
				}
				if s, ok := nv.(string); !ok || !strings.HasPrefix(s, "str_len") {
					t.Fatalf("nested user-map scalar %q was skeletonized instead of string-redacted: %v", nk, nv)
				}
			}
		}
	}

	// 2. Passive mode on CreateDocument (no query header/content-type) MUST NOT emit sqlSkeleton or exprSkeletons.
	var passiveCreateBuf syncBuffer
	pCreate, err := NewRecorderWithWriter(Config{
		Mode:          ModePassive,
		FlushInterval: time.Hour,
	}, "azure-cosmos-nosql", &passiveCreateBuf)
	if err != nil {
		t.Fatalf("NewRecorderWithWriter(create): %v", err)
	}
	pCreate.Observe(createPair)
	if err := pCreate.Close(context.Background()); err != nil {
		t.Fatalf("pCreate.Close: %v", err)
	}
	createOut := passiveCreateBuf.String()
	for _, s := range secrets {
		if strings.Contains(createOut, s) {
			t.Fatalf("passive CreateDocument leaked %q in %s", s, createOut)
		}
	}
	var createSummary SummaryRecord
	if err := json.Unmarshal([]byte(strings.TrimSpace(createOut)), &createSummary); err != nil {
		t.Fatalf("unmarshal createSummary: %v", err)
	}
	if createSummary.SQLSkeleton != "" || len(createSummary.ExprSkeletons) != 0 {
		t.Fatalf("non-query CreateDocument must not emit skeletons, got sql=%q expr=%v",
			createSummary.SQLSkeleton, createSummary.ExprSkeletons)
	}

	// 3. Passive mode on actual Cosmos QueryItems requests (x-ms-documentdb-isquery or application/query+json)
	// emits sanitized sqlSkeleton with built-ins preserved and unknown calls redacted to #fn.
	for _, hdr := range []http.Header{
		{"Content-Type": []string{"application/json"}, "x-ms-documentdb-isquery": []string{"True"}},
		{"Content-Type": []string{"application/query+json; charset=utf-8"}, "x-ms-documentdb-query": []string{"true"}},
	} {
		var passiveQueryBuf syncBuffer
		pQuery, err := NewRecorderWithWriter(Config{
			Mode:          ModePassive,
			FlushInterval: time.Hour,
		}, "azure-cosmos-nosql", &passiveQueryBuf)
		if err != nil {
			t.Fatalf("NewRecorderWithWriter(query): %v", err)
		}
		pQuery.Observe(RawPair{
			SourceOp:       "azure-cosmos.POST",
			Method:         http.MethodPost,
			RequestHeaders: hdr,
			RequestBody:    []byte(`{"query":"SELECT COUNT(1) FROM users c WHERE ST_DISTANCE(c.loc, @pt) < 500 AND AKIAIOSFODNN7EXAMPLE(1) = 1 AND ST_SECRET_KEY(2) = 2"}`),
			StatusCode:     http.StatusOK,
		})
		if err := pQuery.Close(context.Background()); err != nil {
			t.Fatalf("pQuery.Close: %v", err)
		}
		queryOut := passiveQueryBuf.String()
		var querySummary SummaryRecord
		if err := json.Unmarshal([]byte(strings.TrimSpace(queryOut)), &querySummary); err != nil {
			t.Fatalf("unmarshal querySummary: %v", err)
		}
		// Blank out live RFC3339Nano Timestamp before scanning serialized summary fields
		// so numeric literals like "500" cannot spuriously match nanosecond wall-clock digits.
		scrubbed := querySummary
		scrubbed.Timestamp = ""
		scrubbedBytes, err := json.Marshal(scrubbed)
		if err != nil {
			t.Fatalf("marshal scrubbed querySummary: %v", err)
		}
		scrubbedOut := string(scrubbedBytes)
		for _, forbidden := range []string{"users", "loc", "@pt", "500", "AKIAIOSFODNN7EXAMPLE", "ST_SECRET_KEY"} {
			if strings.Contains(scrubbedOut, forbidden) || strings.Contains(querySummary.SQLSkeleton, forbidden) {
				t.Fatalf("passive QueryItems leaked %q in %s", forbidden, scrubbedOut)
			}
		}
		want := "SELECT COUNT(0) FROM #root #ident WHERE ST_DISTANCE(#ident, @p) < 0 AND #fn(0) = 0 AND #fn(0) = 0"
		if querySummary.SQLSkeleton != want {
			t.Fatalf("QueryItems sqlSkeleton = %q, want %q", querySummary.SQLSkeleton, want)
		}
	}
}

func TestAlwaysCaptureErrorsAndRecordErrorsMode(t *testing.T) {
	// 1. ModeRecordSanitized with SampleRate=0.0 and AlwaysCaptureErrors=true captures 100% of HTTP >= 400 and SemanticGuard != "" before sampling.
	var sanitizedBuf syncBuffer
	cfgSan := DefaultConfig()
	cfgSan.Mode = ModeRecordSanitized
	cfgSan.SampleRate = 0.0
	recSan, err := NewRecorderWithWriter(cfgSan, "aws-dynamodb", &sanitizedBuf)
	if err != nil {
		t.Fatalf("NewRecorderWithWriter(record_sanitized): %v", err)
	}
	if !recSan.CapturesBody() || !recSan.CapturesResponseBody() {
		t.Fatalf("expected CapturesBody && CapturesResponseBody true for ModeRecordSanitized")
	}
	recSan.Observe(RawPair{SourceOp: "ok_200", Method: http.MethodPost, StatusCode: http.StatusOK})
	recSan.Observe(RawPair{SourceOp: "err_400", Method: http.MethodPost, StatusCode: http.StatusBadRequest})
	recSan.Observe(RawPair{SourceOp: "guard_200", Method: http.MethodPost, StatusCode: http.StatusOK, SemanticGuard: "ddb.gsi_consistent_read"})
	if err := recSan.Close(context.Background()); err != nil {
		t.Fatalf("recSan.Close: %v", err)
	}
	sanLines := strings.Split(strings.TrimSpace(sanitizedBuf.String()), "\n")
	if len(sanLines) != 2 {
		t.Fatalf("expected 2 captured error records (400 + semanticGuard), got %d:\n%s", len(sanLines), sanitizedBuf.String())
	}
	if strings.Contains(sanitizedBuf.String(), "ok_200") || !strings.Contains(sanitizedBuf.String(), "err_400") || !strings.Contains(sanitizedBuf.String(), "guard_200") {
		t.Fatalf("unexpected captured records:\n%s", sanitizedBuf.String())
	}

	// 2. AlwaysCaptureErrors=false with SampleRate=0.0 captures 0 error records.
	var disabledBuf syncBuffer
	cfgNoErr := DefaultConfig()
	cfgNoErr.Mode = ModeRecordSanitized
	cfgNoErr.SampleRate = 0.0
	cfgNoErr.AlwaysCaptureErrors = false
	recNoErr, err := NewRecorderWithWriter(cfgNoErr, "aws-dynamodb", &disabledBuf)
	if err != nil {
		t.Fatalf("NewRecorderWithWriter(no-err): %v", err)
	}
	recNoErr.Observe(RawPair{SourceOp: "err_500", Method: http.MethodPost, StatusCode: http.StatusInternalServerError})
	if err := recNoErr.Close(context.Background()); err != nil {
		t.Fatalf("recNoErr.Close: %v", err)
	}
	if strings.TrimSpace(disabledBuf.String()) != "" {
		t.Fatalf("expected 0 captures with SampleRate=0 & AlwaysCaptureErrors=false, got:\n%s", disabledBuf.String())
	}

	// 3. ModeRecordErrors captures only errors regardless of SampleRate=1.0, and CapturesBody/ResponseBody are true.
	var errOnlyBuf syncBuffer
	cfgErrOnly := DefaultConfig()
	cfgErrOnly.Mode = ModeRecordErrors
	cfgErrOnly.SampleRate = 1.0
	recErrOnly, err := NewRecorderWithWriter(cfgErrOnly, "azure-cosmos-nosql", &errOnlyBuf)
	if err != nil {
		t.Fatalf("NewRecorderWithWriter(record_errors): %v", err)
	}
	if !recErrOnly.CapturesBody() || !recErrOnly.CapturesResponseBody() || recErrOnly.Mode() != ModeRecordErrors {
		t.Fatalf("unexpected record_errors recorder state: mode=%q body=%v resp=%v", recErrOnly.Mode(), recErrOnly.CapturesBody(), recErrOnly.CapturesResponseBody())
	}
	recErrOnly.Observe(RawPair{SourceOp: "ok_skip", Method: http.MethodGet, StatusCode: http.StatusOK})
	recErrOnly.Observe(RawPair{SourceOp: "err_404", Method: http.MethodGet, StatusCode: http.StatusNotFound, RequestBody: []byte(`{"id":"secret"}`), ResponseBody: []byte(`{"code":"NotFound"}`)})
	recErrOnly.Observe(RawPair{SourceOp: "guard_warn", Method: http.MethodPost, StatusCode: http.StatusOK, SemanticGuard: "cosmos.cross_partition"})
	if err := recErrOnly.Close(context.Background()); err != nil {
		t.Fatalf("recErrOnly.Close: %v", err)
	}
	errOnlyLines := strings.Split(strings.TrimSpace(errOnlyBuf.String()), "\n")
	if len(errOnlyLines) != 2 {
		t.Fatalf("expected 2 records in ModeRecordErrors, got %d:\n%s", len(errOnlyLines), errOnlyBuf.String())
	}
	if strings.Contains(errOnlyBuf.String(), "ok_skip") || !strings.Contains(errOnlyBuf.String(), "err_404") || !strings.Contains(errOnlyBuf.String(), "guard_warn") {
		t.Fatalf("unexpected ModeRecordErrors output:\n%s", errOnlyBuf.String())
	}
}

func TestSanitizeCaptureCorrelatedDynamoDBAndCosmosTokens(t *testing.T) {
	// 1. DynamoDB: correlated #n_<hash4>, :v_<hash4>, and f_<hash4> across expressions and attribute maps.
	ddbPair := RawPair{
		BridgeID: "aws-dynamodb",
		SourceOp: "dynamodb.Query",
		Method:   http.MethodPost,
		Path:     "/",
		RequestHeaders: http.Header{
			"Content-Type": []string{"application/x-amz-json-1.0"},
		},
		RequestBody: []byte(`{
			"TableName": "SecretOrders",
			"KeyConditionExpression": "tenant_id = :t AND begins_with(#sk, :pfx)",
			"FilterExpression": "#st = :st AND tenant_id <> :t AND user.email = :email AND SecretFn(secretArg) = :st",
			"UpdateExpression": "SET #st = :st, retries = if_not_exists(retries, :zero) + :one",
			"ConditionExpression": "attribute_exists(tenant_id) AND #sk = :pfx",
			"ProjectionExpression": "tenant_id, #st, user.email",
			"ExpressionAttributeNames": {"#sk": "sortKeySecret", "#st": "statusSecret"},
			"ExpressionAttributeValues": {
				":t": {"S": "acme-secret"},
				":pfx": {"S": "ord-secret"},
				":st": {"S": "ACTIVE_SECRET"},
				":email": {"S": "alice@secret.invalid"},
				":zero": {"N": "0"},
				":one": {"N": "1"}
			},
			"Item": {"tenant_id": {"S": "acme-secret"}}
		}`),
		StatusCode: http.StatusBadRequest,
	}
	ddbRec, err := SanitizeCapture(ddbPair)
	if err != nil {
		t.Fatalf("SanitizeCapture(ddb): %v", err)
	}
	for _, secret := range []string{"SecretOrders", "tenant_id", "sortKeySecret", "statusSecret", "acme-secret", "ord-secret", "ACTIVE_SECRET", "alice@secret.invalid", "SecretFn", "secretArg", "retries", "email"} {
		if strings.Contains(ddbRec.RequestBody, secret) {
			t.Fatalf("DDB correlated capture leaked %q in:\n%s", secret, ddbRec.RequestBody)
		}
	}
	var ddbObj map[string]any
	if err := json.Unmarshal([]byte(ddbRec.RequestBody), &ddbObj); err != nil {
		t.Fatalf("unmarshal DDB body: %v", err)
	}
	ean := ddbObj["ExpressionAttributeNames"].(map[string]any)
	eav := ddbObj["ExpressionAttributeValues"].(map[string]any)
	kce := ddbObj["KeyConditionExpression"].(string)
	fe := ddbObj["FilterExpression"].(string)
	ue := ddbObj["UpdateExpression"].(string)
	ce := ddbObj["ConditionExpression"].(string)
	pe := ddbObj["ProjectionExpression"].(string)

	wantN_sk := "#n_" + shortHash4("exprname:#sk")
	wantN_st := "#n_" + shortHash4("exprname:#st")
	wantV_t := ":v_" + shortHash4("exprval::t")
	wantV_pfx := ":v_" + shortHash4("exprval::pfx")
	wantV_st := ":v_" + shortHash4("exprval::st")
	wantF_tenant := "f_" + shortHash4("field:tenant_id")
	wantF_user := "f_" + shortHash4("field:user")
	wantF_email := "f_" + shortHash4("field:email")

	if _, ok := ean[wantN_sk]; !ok {
		t.Fatalf("missing correlated #n token %q in ExpressionAttributeNames %+v", wantN_sk, ean)
	}
	if _, ok := ean[wantN_st]; !ok {
		t.Fatalf("missing correlated #n token %q in ExpressionAttributeNames %+v", wantN_st, ean)
	}
	if _, ok := eav[wantV_t]; !ok {
		t.Fatalf("missing correlated :v token %q in ExpressionAttributeValues %+v", wantV_t, eav)
	}
	if _, ok := eav[wantV_pfx]; !ok {
		t.Fatalf("missing correlated :v token %q in ExpressionAttributeValues %+v", wantV_pfx, eav)
	}
	if !strings.Contains(kce, wantF_tenant+" = "+wantV_t) || !strings.Contains(kce, "begins_with("+wantN_sk+", "+wantV_pfx+")") {
		t.Fatalf("KeyConditionExpression correlation mismatch: %q", kce)
	}
	if !strings.Contains(fe, wantN_st+" = "+wantV_st) || !strings.Contains(fe, wantF_tenant+" <> "+wantV_t) ||
		!strings.Contains(fe, wantF_user+"."+wantF_email) || !strings.Contains(fe, "#fn(") {
		t.Fatalf("FilterExpression correlation mismatch: %q", fe)
	}
	if !strings.Contains(ue, "SET "+wantN_st+" = "+wantV_st) || !strings.Contains(ue, "if_not_exists(") {
		t.Fatalf("UpdateExpression correlation mismatch: %q", ue)
	}
	if !strings.Contains(ce, "attribute_exists("+wantF_tenant+")") || !strings.Contains(ce, wantN_sk+" = "+wantV_pfx) {
		t.Fatalf("ConditionExpression correlation mismatch: %q", ce)
	}
	if !strings.Contains(pe, wantF_tenant) || !strings.Contains(pe, wantN_st) || !strings.Contains(pe, wantF_user+"."+wantF_email) {
		t.Fatalf("ProjectionExpression correlation mismatch: %q", pe)
	}
	// Item keys still use key_len...
	itemMap := ddbObj["Item"].(map[string]any)
	for ik := range itemMap {
		if !strings.HasPrefix(ik, "key_len") {
			t.Fatalf("Item key %q expected key_len prefix", ik)
		}
	}

	// 2. Cosmos SQL: correlated @p_<hash4> and f_<hash4> across query + parameters array AND map.
	cosmosPair := RawPair{
		BridgeID: "azure-cosmos-nosql",
		SourceOp: "cosmos.QueryItems",
		Method:   http.MethodPost,
		Path:     "/dbs/secretdb/colls/secretcoll/docs",
		RequestHeaders: http.Header{
			"Content-Type":            []string{"application/query+json"},
			"x-ms-documentdb-isquery": []string{"true"},
		},
		RequestBody: []byte(`{
			"query": "SELECT c.email FROM secretUsers c WHERE c.tenantId = @tenantParam AND c.tier = @tierParam AND CustomUDF(c.pin) = 1",
			"parameters": [
				{"name": "@tenantParam", "value": "secret-tenant-999"},
				{"name": "@tierParam", "value": "enterprise-secret"}
			]
		}`),
		StatusCode: http.StatusBadRequest,
	}
	cosmosRec, err := SanitizeCapture(cosmosPair)
	if err != nil {
		t.Fatalf("SanitizeCapture(cosmos): %v", err)
	}
	for _, secret := range []string{"secretUsers", "email", "tenantId", "tier", "@tenantParam", "@tierParam", "CustomUDF", "pin", "secret-tenant-999", "enterprise-secret"} {
		if strings.Contains(cosmosRec.RequestBody, secret) {
			t.Fatalf("Cosmos correlated capture leaked %q in:\n%s", secret, cosmosRec.RequestBody)
		}
	}
	var cosmosObj map[string]any
	if err := json.Unmarshal([]byte(cosmosRec.RequestBody), &cosmosObj); err != nil {
		t.Fatalf("unmarshal Cosmos body: %v", err)
	}
	wantP_tenant := "@p_" + shortHash4("param:@tenantParam")
	wantP_tier := "@p_" + shortHash4("param:@tierParam")
	wantF_c := "f_" + shortHash4("field:c")
	wantF_email2 := "f_" + shortHash4("field:email")
	wantF_tenantId := "f_" + shortHash4("field:tenantId")

	qStr := cosmosObj["query"].(string)
	if !strings.Contains(qStr, wantF_c+"."+wantF_email2) ||
		!strings.Contains(qStr, wantF_c+"."+wantF_tenantId+" = "+wantP_tenant) ||
		!strings.Contains(qStr, wantP_tier) ||
		!strings.Contains(qStr, "#fn(") {
		t.Fatalf("Cosmos correlated query mismatch: %q", qStr)
	}
	paramsArr := cosmosObj["parameters"].([]any)
	p0 := paramsArr[0].(map[string]any)
	p1 := paramsArr[1].(map[string]any)
	if p0["name"] != wantP_tenant || p1["name"] != wantP_tier {
		t.Fatalf("Cosmos parameters array name correlation mismatch: %+v", paramsArr)
	}
	if !strings.HasPrefix(p0["value"].(string), "str_len") || !strings.HasPrefix(p1["value"].(string), "str_len") {
		t.Fatalf("Cosmos parameters array value not sanitized: %+v", paramsArr)
	}

	// Also verify parameters as a map {"@tenantParam": "secret-val"}.
	cosmosMapPair := cosmosPair
	cosmosMapPair.RequestBody = []byte(`{"query":"SELECT * FROM c WHERE c.x = @tenantParam","parameters":{"@tenantParam":"secret-val"}}`)
	cosmosMapRec, err := SanitizeCapture(cosmosMapPair)
	if err != nil {
		t.Fatalf("SanitizeCapture(cosmos map): %v", err)
	}
	var cosmosMapObj map[string]any
	if err := json.Unmarshal([]byte(cosmosMapRec.RequestBody), &cosmosMapObj); err != nil {
		t.Fatalf("unmarshal Cosmos map body: %v", err)
	}
	pmap := cosmosMapObj["parameters"].(map[string]any)
	if v, ok := pmap[wantP_tenant]; !ok || !strings.HasPrefix(v.(string), "str_len") {
		t.Fatalf("Cosmos parameters map correlation mismatch: %+v (want key %q)", pmap, wantP_tenant)
	}
}
