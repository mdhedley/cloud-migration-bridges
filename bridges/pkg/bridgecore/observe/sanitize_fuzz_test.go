package observe

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

func FuzzSanitizeCapture(f *testing.F) {
	f.Add("AKIAIOSFODNN7EXAMPLE_SECRET", "SuperSecretPlaintextValue123", "MySecretSAS987654", "123456789012", []byte(`{"TableName":"T","Item":{"secret":{"S":"val"}}}`))
	f.Add("Bearer eyJhbGciOiJSUzI1NiJ9.payload.sig", "SecretDatabasePassword999", "sig_token_abc12345", "998877665544", []byte(`<Error><Code>Bad</Code><Message>secret</Message></Error>`))
	f.Add("SharedKey acct:secretHmacKey==", "KMSKeyMaterialBytes12345", "az_sas_token_xyz99", "555566667777", []byte(`{"query":"SELECT * FROM c WHERE c.x = 'hello'"}`))
	f.Add("AKIAIOSFODNN7EXAMPLE_SECRET", "AKIAIOSFODNN7EXAMPLE", "MySecretSAS987654", "123456789012", []byte(`{"id":"d1","query":"AKIAIOSFODNN7EXAMPLE(1)","nested":{"query":"NESTED_SECRET(2)","Statement":"NESTED_STMT(3)"}}`))
	f.Add("AKIAIOSFODNN7EXAMPLE_SECRET", "Secret-With-Hyphens-123", "MySecretSAS987654", "123456789012", []byte(`{"TableName":"T","Item":{"secret":{"S":"Secret-With-Hyphens-123"}}}`))

	f.Fuzz(func(t *testing.T, authSecret, payloadSecret, sasSecret, acctDigits string, rawBody []byte) {
		// Normalize injected markers to >= 8 printable ASCII chars so substring checks are meaningful.
		normalizeMarker := func(s, fallback string) string {
			clean := strings.Map(func(r rune) rune {
				if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' {
					return r
				}
				return -1
			}, s)
			if len(clean) < 8 {
				return fallback
			}
			return clean
		}

		mAuth := normalizeMarker(authSecret, "AKIAFUZZSECRET01")
		mPayload := normalizeMarker(payloadSecret, "PAYLOADFUZZSECRET02")
		mSAS := normalizeMarker(sasSecret, "SASFUZZSECRET03")
		mAcct := "123456789012"
		if len(acctDigits) == 12 && strings.Trim(acctDigits, "0123456789") == "" {
			mAcct = acctDigits
		}

		b64Payload := base64.StdEncoding.EncodeToString([]byte(mPayload))
		// SQL/DynamoDB expression identifiers cannot contain '-' (subtraction operator);
		// keep '-' in mPayload to test hyphenated secret redaction while using valid tokens here.
		identPayload := strings.ReplaceAll(mPayload, "-", "_")
		fnMarker := "FUZZFN_" + strings.ToUpper(identPayload)
		exprNameKey := "#n_" + identPayload
		exprValKey := ":v_" + identPayload
		cosmosParamKey := "@p_" + identPayload
		fieldMarker := "fld_" + identPayload
		itemPayload := map[string]any{
			mPayload: map[string]any{"S": mPayload},
			"status": map[string]any{"S": mPayload},
			"code":   map[string]any{"S": mPayload},
			"__type": map[string]any{"S": mPayload},
			"query":  map[string]any{"S": fnMarker + "(1)"},
			"nested": map[string]any{
				"M": map[string]any{
					"code": map[string]any{"S": mPayload},
					"list": map[string]any{
						"L": []any{
							map[string]any{"M": map[string]any{"id": map[string]any{"S": mPayload}}},
						},
					},
				},
			},
		}
		jsonBodyWithCode, _ := json.Marshal(map[string]any{
			"TableName":              mPayload,
			"Plaintext":              b64Payload,
			"CiphertextBlob":         b64Payload,
			"SecretString":           mPayload,
			"SecretBinary":           b64Payload,
			"code":                   mPayload,
			"Code":                   mPayload,
			"__type":                 mPayload,
			"Item":                   itemPayload,
			"query":                  "SELECT * FROM c WHERE " + fnMarker + "(c." + fieldMarker + ") = '" + mPayload + "' AND c." + fieldMarker + " = " + cosmosParamKey + " AND ST_" + fnMarker + "(1) = 1",
			"parameters":             []any{map[string]any{"name": cosmosParamKey, "value": mPayload}},
			"Statement":              fnMarker + "(1)",
			"KeyConditionExpression": fieldMarker + " = " + exprValKey,
			"FilterExpression":       exprNameKey + " = " + exprValKey + " AND " + fnMarker + "(" + mPayload + ")",
			"ExpressionAttributeNames": map[string]any{
				exprNameKey: fieldMarker,
			},
			"ExpressionAttributeValues": map[string]any{
				exprValKey: map[string]any{"S": mPayload},
			},
			"nested": map[string]any{
				"query":            fnMarker + "(1)",
				"Statement":        fnMarker + "(2)",
				"FilterExpression": fnMarker + "(3)",
			},
		})
		correlatedCosmosMapBody, _ := json.Marshal(map[string]any{
			"query":      "SELECT * FROM c WHERE c." + fieldMarker + " = " + cosmosParamKey,
			"parameters": map[string]any{cosmosParamKey: mPayload},
		})
		jsonBodyBareCall, _ := json.Marshal(map[string]any{
			"id":        "doc-1",
			"query":     fnMarker + "(1)",
			"Statement": fnMarker + "(2)",
			"nested": map[string]any{
				"query":     mPayload + "(1)",
				"Statement": mPayload + "(2)",
			},
		})
		jsonErrRespBody, _ := json.Marshal(map[string]any{
			"__type": "com.amazonaws.dynamodb.v20120810#ValidationException",
			"code":   "ValidationException",
			"CancellationReasons": []any{
				map[string]any{
					"Code":    "ConditionalCheckFailed",
					"Message": mPayload,
					"Item":    itemPayload,
				},
			},
			"userPayload": map[string]any{
				"code":             mPayload,
				"__type":           mPayload,
				"query":            fnMarker + "(1)",
				"Statement":        fnMarker + "(2)",
				"FilterExpression": fnMarker + "(3)",
			},
		})

		// Also test arbitrary fuzzer-supplied rawBody injected with mPayload.
		injectedRaw := append([]byte(nil), rawBody...)
		if len(injectedRaw) > 4096 {
			injectedRaw = injectedRaw[:4096]
		}
		injectedRaw = append(injectedRaw, []byte(" "+mPayload)...)

		type fuzzCase struct {
			contentType string
			statusCode  int
			reqBody     []byte
			respBody    []byte
			query       string
		}
		cases := []fuzzCase{
			{
				contentType: "application/json",
				statusCode:  http.StatusBadRequest,
				reqBody:     jsonBodyWithCode,
				respBody:    jsonErrRespBody,
				query:       "sig=" + url.QueryEscape(mSAS) + "&item=" + url.QueryEscape(mPayload) + "&" + url.QueryEscape(mPayload) + "=" + url.QueryEscape(mPayload) + "&sksig=" + url.QueryEscape(mSAS) + "&X-Amz-Security-Token=" + url.QueryEscape(mAuth),
			},
			{
				contentType: "application/json",
				statusCode:  http.StatusOK,
				reqBody:     jsonBodyWithCode,
				respBody:    jsonBodyWithCode,
				query:       "Action=PutItem&" + url.QueryEscape(mPayload) + "=" + url.QueryEscape(mPayload),
			},
			{
				contentType: "application/json",
				statusCode:  http.StatusCreated,
				reqBody:     jsonBodyBareCall,
				respBody:    jsonBodyBareCall,
				query:       "api-version=2020-07-15",
			},
			{
				contentType: "application/json",
				statusCode:  http.StatusBadRequest,
				reqBody:     injectedRaw,
				respBody:    injectedRaw,
				query:       "sig=" + url.QueryEscape(mSAS) + "&item=" + url.QueryEscape(mPayload),
			},
			{
				contentType: "application/json",
				statusCode:  http.StatusCreated,
				reqBody:     correlatedCosmosMapBody,
				respBody:    correlatedCosmosMapBody,
				query:       "api-version=2020-07-15",
			},
			{
				contentType: "application/x-www-form-urlencoded",
				statusCode:  http.StatusOK,
				reqBody:     []byte(mPayload),
				respBody:    []byte(mPayload),
				query:       "api-version=2023-11-03&" + url.QueryEscape(mPayload) + "=" + url.QueryEscape(mSAS),
			},
			{
				contentType: "application/json",
				statusCode:  http.StatusCreated,
				reqBody:     correlatedCosmosMapBody,
				respBody:    correlatedCosmosMapBody,
				query:       "api-version=2020-07-15",
			},
			{
				contentType: "application/x-www-form-urlencoded",
				statusCode:  http.StatusBadRequest,
				reqBody:     []byte("Action=SendMessage&" + url.QueryEscape(mPayload) + "=" + url.QueryEscape(mSAS) + "&sksig=" + url.QueryEscape(mAuth)),
				respBody:    []byte("Action=SendMessage&" + url.QueryEscape(mPayload) + "=" + url.QueryEscape(mSAS)),
				query:       "key=" + url.QueryEscape(mPayload),
			},
		}

		for idx, tc := range cases {
			pair := RawPair{
				Timestamp: time.Unix(1700000000, 0).UTC(),
				BridgeID:  "fuzz-bridge",
				SourceOp:  "fuzz.Op",
				Method:    http.MethodPost,
				Path:      "/" + mAcct + "/" + mPayload,
				Query:     tc.query,
				RequestHeaders: http.Header{
					"Authorization":        []string{"Bearer " + mAuth},
					"X-Amz-Security-Token": []string{mAuth},
					"X-Ms-Copy-Source":     []string{"https://example.invalid/c/b?sv=2023-11-03&sig=" + url.QueryEscape(mSAS)},
					"X-Custom-Secret":      []string{mPayload},
					"Content-Type":         []string{tc.contentType},
				},
				RequestBody: tc.reqBody,
				StatusCode:  tc.statusCode,
				ResponseHeaders: http.Header{
					"Content-Type":          []string{tc.contentType},
					"X-Custom-Resp":         []string{mPayload},
					"X-Bridge-Error-Origin": []string{"bridge-validation"},
				},
				ResponseBody: tc.respBody,
			}

			rec, err := SanitizeCapture(pair)
			if err != nil {
				t.Fatalf("case %d SanitizeCapture err: %v", idx, err)
			}
			encoded, err := json.Marshal(rec)
			if err != nil {
				t.Fatalf("case %d json.Marshal err: %v", idx, err)
			}
			out := string(encoded)
			for _, needle := range []string{mAuth, mPayload, mSAS, b64Payload, fnMarker} {
				if strings.Contains(out, needle) {
					t.Fatalf("case %d leaked secret marker %q in sanitized capture:\n%s", idx, needle, out)
				}
			}
			if mAcct != "000000000000" && strings.Contains(out, mAcct) {
				t.Fatalf("case %d leaked 12-digit account ID %q in sanitized capture:\n%s", idx, mAcct, out)
			}
			// Verify deterministic token correlation for DDB & Cosmos cases.
			if idx == 0 || idx == 1 {
				var reqMap map[string]any
				if uerr := json.Unmarshal([]byte(rec.RequestBody), &reqMap); uerr != nil {
					t.Fatalf("case %d unmarshal sanitized RequestBody: %v", idx, uerr)
				}
				wantN := "#n_" + shortHash4("exprname:"+exprNameKey)
				wantV := ":v_" + shortHash4("exprval:"+exprValKey)
				wantP := "@p_" + shortHash4("param:"+cosmosParamKey)
				wantF := "f_" + shortHash4("field:"+fieldMarker)
				ean := reqMap["ExpressionAttributeNames"].(map[string]any)
				eav := reqMap["ExpressionAttributeValues"].(map[string]any)
				if _, ok := ean[wantN]; !ok {
					t.Fatalf("case %d missing correlated #n token %q", idx, wantN)
				}
				if _, ok := eav[wantV]; !ok {
					t.Fatalf("case %d missing correlated :v token %q", idx, wantV)
				}
				if fe, _ := reqMap["FilterExpression"].(string); !strings.Contains(fe, wantN) || !strings.Contains(fe, wantV) {
					t.Fatalf("case %d FilterExpression %q missing %q or %q", idx, fe, wantN, wantV)
				}
				if kce, _ := reqMap["KeyConditionExpression"].(string); !strings.Contains(kce, wantF) || !strings.Contains(kce, wantV) {
					t.Fatalf("case %d KeyConditionExpression %q missing %q or %q", idx, kce, wantF, wantV)
				}
				if q, _ := reqMap["query"].(string); !strings.Contains(q, wantP) || !strings.Contains(q, wantF) {
					t.Fatalf("case %d query %q missing %q or %q", idx, q, wantP, wantF)
				}
				params := reqMap["parameters"].([]any)
				if p0, _ := params[0].(map[string]any); p0["name"] != wantP {
					t.Fatalf("case %d parameters[0].name = %v, want %q", idx, p0["name"], wantP)
				}
			}
			if idx == 4 {
				var reqMap map[string]any
				if uerr := json.Unmarshal([]byte(rec.RequestBody), &reqMap); uerr != nil {
					t.Fatalf("case %d unmarshal sanitized RequestBody: %v", idx, uerr)
				}
				wantP := "@p_" + shortHash4("param:"+cosmosParamKey)
				wantF := "f_" + shortHash4("field:"+fieldMarker)
				if q, _ := reqMap["query"].(string); !strings.Contains(q, wantP) || !strings.Contains(q, wantF) {
					t.Fatalf("case %d query %q missing %q or %q", idx, q, wantP, wantF)
				}
				pmap := reqMap["parameters"].(map[string]any)
				if _, ok := pmap[wantP]; !ok {
					t.Fatalf("case %d parameters map missing %q", idx, wantP)
				}
			}
		}
	})
}
