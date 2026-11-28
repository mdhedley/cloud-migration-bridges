package protocol

import (
	"bytes"
	"io"
	"testing"
)

func TestChecksumsGoldenVectors(t *testing.T) {
	// Empty payload vectors
	if got := ChecksumCRC32Base64(nil); got != "AAAAAA==" {
		t.Errorf("CRC32('') = %q, want AAAAAA==", got)
	}
	if got := ChecksumCRC32CBase64(nil); got != "AAAAAA==" {
		t.Errorf("CRC32C('') = %q, want AAAAAA==", got)
	}
	if got := ChecksumCRC64NVMEBase64(nil); got != "AAAAAAAAAAA=" {
		t.Errorf("CRC64NVME('') = %q, want AAAAAAAAAAA=", got)
	}
	if got := ChecksumAzureCRC64Base64(nil); got != "AAAAAAAAAAA=" {
		t.Errorf("AzureCRC64('') = %q, want AAAAAAAAAAA=", got)
	}
	if got := ChecksumMD5Base64(nil); got != "1B2M2Y8AsgTpgAmY7PhCfg==" {
		t.Errorf("MD5('') = %q", got)
	}
	if got := ChecksumSHA1Base64(nil); got != "2jmj7l5rSw0yVb/vlWAYkK/YBwk=" {
		t.Errorf("SHA1('') = %q", got)
	}
	if got := ChecksumSHA256Base64(nil); got != "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=" {
		t.Errorf("SHA256('') = %q", got)
	}

	// Standard check value "123456789"
	check := []byte("123456789")
	if got := CRC32IEEE(check); got != 0xCBF43926 {
		t.Errorf("CRC32('123456789') = 0x%08x, want 0xCBF43926", got)
	}
	if got := FormatAWSCrc32Header(CRC32IEEE(check)); got != "3421780262" {
		t.Errorf("FormatAWSCrc32Header = %q, want 3421780262", got)
	}
	if got := ChecksumCRC32Base64(check); got != "y/Q5Jg==" {
		t.Errorf("CRC32B64('123456789') = %q, want y/Q5Jg==", got)
	}
	if got := CRC32C(check); got != 0xE3069283 {
		t.Errorf("CRC32C('123456789') = 0x%08x, want 0xE3069283", got)
	}
	if got := ChecksumCRC32CBase64(check); got != "4waSgw==" {
		t.Errorf("CRC32CB64('123456789') = %q, want 4waSgw==", got)
	}
	if got := CRC64NVME(check); got != 0xAE8B14860A799888 {
		t.Errorf("CRC64NVME('123456789') = 0x%016x, want 0xAE8B14860A799888", got)
	}
	if got := ChecksumCRC64NVMEBase64(check); got != "rosUhgp5mIg=" {
		t.Errorf("CRC64NVMEB64('123456789') = %q, want rosUhgp5mIg=", got)
	}
	if got := ChecksumAzureCRC64Base64(check); got != "iJh5CoYUi64=" {
		t.Errorf("AzureCRC64B64('123456789') = %q, want iJh5CoYUi64=", got)
	}

	// Live AWS S3 golden vector: "hello-s3-bridge"
	s3Body := []byte("hello-s3-bridge")
	if got := ChecksumCRC32Base64(s3Body); got != "Jjiemw==" {
		t.Errorf("S3 CRC32('hello-s3-bridge') = %q, want Jjiemw==", got)
	}
	if got := ChecksumCRC32CBase64(s3Body); got != "xxdmcQ==" {
		t.Errorf("S3 CRC32C('hello-s3-bridge') = %q, want xxdmcQ==", got)
	}
	if got := ChecksumCRC64NVMEBase64(s3Body); got != "Y1iOygEpuls=" {
		t.Errorf("S3 CRC64NVME('hello-s3-bridge') = %q, want Y1iOygEpuls=", got)
	}
	if got := ChecksumSHA1Base64(s3Body); got != "7OeOBpP5B9VFdfhy14DK1zhpKTM=" {
		t.Errorf("S3 SHA1('hello-s3-bridge') = %q", got)
	}
	if got := ChecksumSHA256Base64(s3Body); got != "cwLrkiL6wLuKiv1XScVTP9bthMAjhsaD5ediEZo8euA=" {
		t.Errorf("S3 SHA256('hello-s3-bridge') = %q", got)
	}

	// Live Azure Blob golden vectors: "hello-gcp-bridge"
	azureBody := []byte("hello-gcp-bridge")
	if got := ChecksumAzureCRC64Base64(azureBody); got != "z+QzxxH3fnY=" {
		t.Errorf("Azure x-ms-content-crc64('hello-gcp-bridge') = %q, want z+QzxxH3fnY=", got)
	}
	if got := ChecksumMD5Base64(azureBody); got != "jNFT8+OvEZ6lVVfsE7+3Cg==" {
		t.Errorf("Azure x-ms-blob-content-md5('hello-gcp-bridge') = %q, want jNFT8+OvEZ6lVVfsE7+3Cg==", got)
	}

	// Live AWS SQS golden body MD5 vector
	sqsBody := []byte(`{"hello":"bridge"}`)
	if got := ChecksumMD5Hex(sqsBody); got != "8358e80787dd878645224d2af88c8423" {
		t.Errorf("SQS MD5OfMessageBody = %q, want 8358e80787dd878645224d2af88c8423", got)
	}
}

func TestSQSMessageAttributesMD5(t *testing.T) {
	// Empty map => omitted ("")
	if got := SQSMessageAttributesMD5(nil); got != "" {
		t.Fatalf("empty attrs MD5 = %q, want empty", got)
	}

	// Only internal bridge attributes => omitted ("")
	internalOnly := map[string]SQSMessageAttribute{
		"_bridge_meta":    {DataType: "String", StringValue: "{}"},
		"googclient_foo":  {DataType: "String", StringValue: "bar"},
		"ce-actorsubject": {DataType: "String", StringValue: "user:alice"},
		"x-bridge-mode":   {DataType: "String", StringValue: "BILINGUAL_NATIVE"},
		"_t.count":        {DataType: "String", StringValue: "Number.int"},
		"_sqs_id":         {DataType: "String", StringValue: "123"},
		"_dedup_id":       {DataType: "String", StringValue: "d1"},
		"_dlq_source_sub": {DataType: "String", StringValue: "sub-1"},
	}
	if got := SQSMessageAttributesMD5(internalOnly); got != "" {
		t.Fatalf("internal-only attrs MD5 = %q, want empty", got)
	}

	// Exact golden SQS SendMessage probe input + internal bridge attributes ignored
	attrs := map[string]SQSMessageAttribute{
		"env":             {DataType: "String", StringValue: "ci"},
		"_bridge_types":   {DataType: "String", StringValue: "ignored"},
		"ce-actorsubject": {DataType: "String", StringValue: "ignored"},
		"X-Bridge-Trace":  {DataType: "String", StringValue: "ignored"},
		"googclient_seq":  {DataType: "Number", StringValue: "1"},
		"_t.env":          {DataType: "String", StringValue: "String"},
		"_sqs_id":         {DataType: "String", StringValue: "ignored"},
		"_dedup_id":       {DataType: "String", StringValue: "ignored"},
		"_dlq_attempt":    {DataType: "String", StringValue: "ignored"},
	}
	got := SQSMessageAttributesMD5(attrs)
	const want = "f10dda4726058489b97ca26e2fb9d0e1"
	if got != want {
		t.Fatalf("SQSMessageAttributesMD5 = %q, want %q", got, want)
	}

	// Binary + custom Number.float attribute determinism across orderings
	mixed := map[string]SQSMessageAttribute{
		"z_bin": {DataType: "Binary.protobuf", BinaryValue: []byte{0xde, 0xad, 0xbe, 0xef}},
		"a_num": {DataType: "Number.float", StringValue: "3.14"},
	}
	h1 := SQSMessageAttributesMD5(mixed)
	h2 := SQSMessageAttributesMD5(mixed)
	if len(h1) != 32 || h1 != h2 {
		t.Fatalf("mixed attrs MD5 invalid/non-deterministic: %q vs %q", h1, h2)
	}
}

func TestHashingReaderStreaming(t *testing.T) {
	payload := []byte("hello-gcp-bridge")
	hr := NewHashingReader(
		bytes.NewReader(payload),
		ChecksumCRC32,
		ChecksumCRC32C,
		ChecksumCRC64NVME,
		ChecksumAzureCRC64,
		ChecksumMD5,
		ChecksumSHA1,
		ChecksumSHA256,
	)

	// Read 3 bytes at a time to exercise incremental streaming.
	var out bytes.Buffer
	buf := make([]byte, 3)
	for {
		n, err := hr.Read(buf)
		if n > 0 {
			out.Write(buf[:n])
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Read err: %v", err)
		}
	}

	if !bytes.Equal(out.Bytes(), payload) {
		t.Fatalf("streamed bytes mismatch")
	}
	if hr.BytesRead() != int64(len(payload)) {
		t.Fatalf("BytesRead = %d, want %d", hr.BytesRead(), len(payload))
	}

	if got, ok := hr.SumBase64(ChecksumAzureCRC64); !ok || got != "z+QzxxH3fnY=" {
		t.Errorf("HashingReader AzureCRC64 = (%q, %v), want z+QzxxH3fnY=", got, ok)
	}
	if got, ok := hr.SumBase64(ChecksumMD5); !ok || got != "jNFT8+OvEZ6lVVfsE7+3Cg==" {
		t.Errorf("HashingReader MD5 = (%q, %v), want jNFT8+OvEZ6lVVfsE7+3Cg==", got, ok)
	}
	if got, ok := hr.SumHex(ChecksumSHA256); !ok || got != ChecksumSHA256Hex(payload) {
		t.Errorf("HashingReader SHA256Hex = (%q, %v), want %q", got, ok, ChecksumSHA256Hex(payload))
	}
	if got, ok := hr.SumUint32(ChecksumCRC32C); !ok || got != CRC32C(payload) {
		t.Errorf("HashingReader CRC32C = (0x%08x, %v), want 0x%08x", got, ok, CRC32C(payload))
	}
}
