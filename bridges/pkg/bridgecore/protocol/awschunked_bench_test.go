package protocol

import (
	"bytes"
	"fmt"
	"io"
	"testing"
)

func BenchmarkAWSChunkedDecoder1MiBStream(b *testing.B) {
	const chunkCount = 16
	const chunkSize = 64 * 1024

	payload := bytes.Repeat([]byte("A"), chunkSize)
	fullPayload := bytes.Repeat(payload, chunkCount)
	var wireBuf bytes.Buffer
	for i := 0; i < chunkCount; i++ {
		fmt.Fprintf(&wireBuf, "%x\r\n", chunkSize)
		wireBuf.Write(payload)
		wireBuf.WriteString("\r\n")
	}
	wireBuf.WriteString("0\r\n")
	fmt.Fprintf(&wireBuf, "x-amz-checksum-crc32c:%s\r\n", ChecksumCRC32CBase64(fullPayload))
	wireBuf.WriteString("\r\n")
	wireBytes := wireBuf.Bytes()

	copyBuf := make([]byte, 64*1024)
	reader := bytes.NewReader(wireBytes)

	b.SetBytes(int64(len(fullPayload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		reader.Reset(wireBytes)
		dec := NewAWSChunkedDecoder(reader, AWSChunkedOptions{
			ExpectedDecodedLength: int64(len(fullPayload)),
			ExpectedTrailers:      []string{"x-amz-checksum-crc32c"},
			VerifyTrailerChecksum: true,
		})
		n, err := io.CopyBuffer(io.Discard, dec, copyBuf)
		if err != nil || n != int64(len(fullPayload)) {
			b.Fatalf("decode failed n=%d err=%v", n, err)
		}
	}
}

func BenchmarkStripAWSChunkedEncoding(b *testing.B) {
	const hdr = "gzip, aws-chunked, br"
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if got := StripAWSChunkedEncoding(hdr); got == "" {
			b.Fatal("empty result")
		}
	}
}
