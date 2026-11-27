package codec

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"
)

func TestSchemaModeParsingAndEnvPrecedence(t *testing.T) {
	// Default empty => BILINGUAL_NATIVE
	m, err := ParseSchemaMode("")
	if err != nil || m != SchemaModeBilingualNative || !m.IsBilingualNative() || m.IsStrictEnvelope() {
		t.Fatalf("empty ParseSchemaMode = (%q, %v)", m, err)
	}

	// Case-insensitive STRICT_ENVELOPE
	m, err = ParseSchemaMode(" strict_envelope ")
	if err != nil || m != SchemaModeStrictEnvelope || !m.IsStrictEnvelope() {
		t.Fatalf("strict ParseSchemaMode = (%q, %v)", m, err)
	}

	// Invalid mode errors
	if _, err := ParseSchemaMode("JSON_ONLY"); err == nil {
		t.Fatalf("expected error on invalid schema mode")
	}

	// Precedence: SCHEMA_MODE > DATA_MODE > MESSAGE_MODE > default
	lookup := func(env map[string]string) func(string) (string, bool) {
		return func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		}
	}

	m, err = SchemaModeFromLookup(lookup(map[string]string{
		EnvSchemaMode:  "STRICT_ENVELOPE",
		EnvDataMode:    "BILINGUAL_NATIVE",
		EnvMessageMode: "BILINGUAL_NATIVE",
	}))
	if err != nil || m != SchemaModeStrictEnvelope {
		t.Fatalf("SCHEMA_MODE precedence failed: (%q, %v)", m, err)
	}

	m, err = SchemaModeFromLookup(lookup(map[string]string{
		EnvDataMode:    "STRICT_ENVELOPE",
		EnvMessageMode: "BILINGUAL_NATIVE",
	}))
	if err != nil || m != SchemaModeStrictEnvelope {
		t.Fatalf("DATA_MODE fallback failed: (%q, %v)", m, err)
	}

	m, err = SchemaModeFromLookup(lookup(map[string]string{
		EnvMessageMode: "STRICT_ENVELOPE",
	}))
	if err != nil || m != SchemaModeStrictEnvelope {
		t.Fatalf("MESSAGE_MODE fallback failed: (%q, %v)", m, err)
	}

	// Invalid highest-precedence env MUST error (do NOT silently fall through!)
	if _, err := SchemaModeFromLookup(lookup(map[string]string{
		EnvSchemaMode: "BOGUS",
		EnvDataMode:   "STRICT_ENVELOPE",
	})); err == nil {
		t.Fatalf("expected error when SCHEMA_MODE=BOGUS even if DATA_MODE is valid")
	}

	// MarshalText / UnmarshalText round-trip
	txt, err := SchemaModeStrictEnvelope.MarshalText()
	if err != nil || string(txt) != "STRICT_ENVELOPE" {
		t.Fatalf("MarshalText = (%q, %v)", string(txt), err)
	}
	var roundTripped SchemaMode
	if err := roundTripped.UnmarshalText(txt); err != nil || roundTripped != SchemaModeStrictEnvelope {
		t.Fatalf("UnmarshalText = (%q, %v)", roundTripped, err)
	}
}

func TestBridgeMetadataHelpers(t *testing.T) {
	if !IsBridgeMetadataKey(MetaBridgeMeta) || !IsBridgeMetadataKey(MetaBridgeTypes) ||
		!IsBridgeMetadataKey("x-bridge-schema-mode") || !IsBridgeMetadataKey("X-Bridge-Actor-Token") {
		t.Errorf("expected bridge metadata keys to match")
	}
	if IsBridgeMetadataKey("_other") || IsBridgeMetadataKey("x-amz-meta-foo") || IsBridgeMetadataKey("pk") {
		t.Errorf("unexpected non-bridge key matched")
	}

	if got := FormatBridgeHeader("Source-Op"); got != "x-bridge-source-op" {
		t.Errorf("FormatBridgeHeader = %q", got)
	}
	if got := FormatBridgeHeader("X-Bridge-Encoding"); got != "x-bridge-encoding" {
		t.Errorf("FormatBridgeHeader double-prefix = %q", got)
	}

	orig := map[string]any{
		"id":                   "order-1",
		MetaBridgeMeta:         map[string]any{"v": 1},
		MetaBridgeTypes:        map[string]any{"qty": "N"},
		"X-Bridge-Audit-Actor": "alice",
	}
	stripped := StripBridgeMetadata(orig)
	if len(stripped) != 1 || stripped["id"] != "order-1" {
		t.Fatalf("StripBridgeMetadata = %+v", stripped)
	}
	// Verify orig was NOT mutated
	if len(orig) != 4 {
		t.Fatalf("StripBridgeMetadata mutated original map!")
	}
}

func TestUnmappedFeatureReporter(t *testing.T) {
	// Empty context returns non-nil Nop
	r := UnmappedFeatureReporterFromContext(context.Background())
	r.ReportUnmappedFeature(context.Background(), "aws-dynamodb", "Streams", "noop")

	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	var countedBridge, countedFeature string
	comp := &CompositeUnmappedFeatureReporter{
		Logger: logger,
		OnCount: func(bridge, feature string) {
			countedBridge = bridge
			countedFeature = feature
		},
	}

	ctx := WithUnmappedFeatureReporter(context.Background(), comp)
	UnmappedFeatureReporterFromContext(ctx).ReportUnmappedFeature(ctx, "aws-s3-advanced", "ObjectTorrent", "unsupported on GCS")

	if countedBridge != "aws-s3-advanced" || countedFeature != "ObjectTorrent" {
		t.Fatalf("OnCount got (%q, %q)", countedBridge, countedFeature)
	}
	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("unmarshal log line: %v", err)
	}
	if entry["level"] != "WARN" || entry["bridge"] != "aws-s3-advanced" || entry["feature"] != "ObjectTorrent" {
		t.Fatalf("unexpected log entry: %+v", entry)
	}
}
