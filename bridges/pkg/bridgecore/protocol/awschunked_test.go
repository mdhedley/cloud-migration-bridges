package protocol

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func buildChunkedStream(chunks [][]byte, signed bool, trailers map[string]string) []byte {
	var buf bytes.Buffer
	dummySig := strings.Repeat("a", 64)
	for _, c := range chunks {
		if signed {
			fmt.Fprintf(&buf, "%x;chunk-signature=%s\r\n", len(c), dummySig)
		} else {
			fmt.Fprintf(&buf, "%x\r\n", len(c))
		}
		buf.Write(c)
		buf.WriteString("\r\n")
	}
	if signed {
		fmt.Fprintf(&buf, "0;chunk-signature=%s\r\n", dummySig)
	} else {
		buf.WriteString("0\r\n")
	}
	for k, v := range trailers {
		fmt.Fprintf(&buf, "%s:%s\r\n", k, v)
	}
	buf.WriteString("\r\n")
	return buf.Bytes()
}

func TestStripAWSChunkedEncoding(t *testing.T) {
	cases := map[string]string{
		"aws-chunked":          "",
		"AWS-CHUNKED":          "",
		"gzip, aws-chunked":    "gzip",
		"aws-chunked, gzip":    "gzip",
		"br,aws-chunked,gzip":  "br, gzip",
		"gzip":                 "gzip",
		"":                     "",
		"aws-chunked, deflate": "deflate",
	}
	for in, want := range cases {
		if got := StripAWSChunkedEncoding(in); got != want {
			t.Errorf("StripAWSChunkedEncoding(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestAWSChunkedDecoderAllModesAndTrailers(t *testing.T) {
	payload := []byte("hello-s3-bridge")
	chunks := [][]byte{[]byte("hello-"), []byte("s3-"), []byte("bridge")}
	dummySig := strings.Repeat("b", 64)

	t.Run("signed_with_crc32_crc32c_crc64nvme_sha1_sha256_trailers", func(t *testing.T) {
		trailers := map[string]string{
			"x-amz-checksum-crc32":     ChecksumCRC32Base64(payload),
			"x-amz-checksum-crc32c":    ChecksumCRC32CBase64(payload),
			"x-amz-checksum-crc64nvme": ChecksumCRC64NVMEBase64(payload),
			"x-amz-checksum-sha1":      ChecksumSHA1Base64(payload),
			"x-amz-checksum-sha256":    ChecksumSHA256Base64(payload),
			"x-amz-trailer-signature":  dummySig,
		}
		wire := buildChunkedStream(chunks, true, trailers)

		var chunkCalls int
		var trailerCalled bool
		var gotTrailerSig string
		dec := NewAWSChunkedDecoder(bytes.NewReader(wire), AWSChunkedOptions{
			ExpectedDecodedLength:  int64(len(payload)),
			RequireChunkSignatures: true,
			ExpectedTrailers: []string{
				"x-amz-checksum-crc32",
				"x-amz-checksum-crc32c",
				"x-amz-checksum-crc64nvme",
				"x-amz-checksum-sha1",
				"x-amz-checksum-sha256",
			},
			VerifyTrailerChecksum: true,
			OnChunk: func(idx int, sum [32]byte, sig string) error {
				chunkCalls++
				if idx < len(chunks) {
					want := sha256.Sum256(chunks[idx])
					if sum != want {
						return fmt.Errorf("chunk %d sha256 mismatch", idx)
					}
				} else if sum != sha256.Sum256(nil) {
					return fmt.Errorf("final chunk sha256 mismatch")
				}
				if len(sig) != 64 {
					return fmt.Errorf("bad sig len %d", len(sig))
				}
				return nil
			},
			OnTrailers: func(tr http.Header, sig string) error {
				trailerCalled = true
				gotTrailerSig = sig
				return nil
			},
		})

		got, err := io.ReadAll(dec)
		if err != nil {
			t.Fatalf("ReadAll err = %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("decoded = %q, want %q", got, payload)
		}
		if chunkCalls != len(chunks)+1 {
			t.Fatalf("OnChunk calls = %d, want %d", chunkCalls, len(chunks)+1)
		}
		if !trailerCalled || gotTrailerSig != dummySig {
			t.Fatalf("OnTrailers = (%v, %q), want (true, %q)", trailerCalled, gotTrailerSig, dummySig)
		}
		if dec.DecodedBytes() != int64(len(payload)) {
			t.Fatalf("DecodedBytes = %d, want %d", dec.DecodedBytes(), len(payload))
		}
		if c32, ok := dec.Checksum(ChecksumCRC32); !ok || c32 != "Jjiemw==" {
			t.Fatalf("Checksum(CRC32) = (%q, %v), want Jjiemw==", c32, ok)
		}
	})

	t.Run("signed_no_trailers_STREAMING_HMAC", func(t *testing.T) {
		wire := buildChunkedStream(chunks, true, nil)
		dec := NewAWSChunkedDecoder(bytes.NewReader(wire), AWSChunkedOptions{
			ExpectedDecodedLength:  int64(len(payload)),
			RequireChunkSignatures: true,
		})
		got, err := io.ReadAll(dec)
		if err != nil {
			t.Fatalf("err = %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("got %q, want %q", got, payload)
		}
	})

	t.Run("unsigned_with_trailer_STREAMING_UNSIGNED_TRAILER", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPut, "/b/k", nil)
		req.Header.Set("x-amz-content-sha256", ContentSHA256StreamingUnsignedTrailer)
		req.Header.Set("x-amz-decoded-content-length", fmt.Sprintf("%d", len(payload)))
		req.Header.Set("x-amz-trailer", "x-amz-checksum-crc64nvme")

		opts, err := AWSChunkedOptionsFromRequest(req)
		if err != nil {
			t.Fatalf("AWSChunkedOptionsFromRequest err: %v", err)
		}
		wire := buildChunkedStream(chunks, false, map[string]string{
			"x-amz-checksum-crc64nvme": ChecksumCRC64NVMEBase64(payload),
		})
		dec := NewAWSChunkedDecoder(bytes.NewReader(wire), opts)
		got, err := io.ReadAll(dec)
		if err != nil {
			t.Fatalf("err = %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("got %q, want %q", got, payload)
		}
	})
}

func TestAWSChunkedDecoderErrors(t *testing.T) {
	payload := []byte("hello-s3-bridge")

	t.Run("bad_checksum_trailer", func(t *testing.T) {
		wire := buildChunkedStream([][]byte{payload}, false, map[string]string{
			"x-amz-checksum-crc32": "AAAAAA==",
		})
		dec := NewAWSChunkedDecoder(bytes.NewReader(wire), AWSChunkedOptions{
			ExpectedDecodedLength: int64(len(payload)),
			ExpectedTrailers:      []string{"x-amz-checksum-crc32"},
			VerifyTrailerChecksum: true,
		})
		_, err := io.ReadAll(dec)
		if !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("err = %v, want ErrChecksumMismatch", err)
		}
	})

	t.Run("decoded_length_mismatch", func(t *testing.T) {
		wire := buildChunkedStream([][]byte{payload}, false, nil)
		dec := NewAWSChunkedDecoder(bytes.NewReader(wire), AWSChunkedOptions{
			ExpectedDecodedLength: int64(len(payload) + 5),
		})
		_, err := io.ReadAll(dec)
		if !errors.Is(err, ErrDecodedLengthMismatch) {
			t.Fatalf("err = %v, want ErrDecodedLengthMismatch", err)
		}
	})

	t.Run("missing_expected_trailer", func(t *testing.T) {
		wire := buildChunkedStream([][]byte{payload}, false, nil)
		dec := NewAWSChunkedDecoder(bytes.NewReader(wire), AWSChunkedOptions{
			ExpectedDecodedLength: int64(len(payload)),
			ExpectedTrailers:      []string{"x-amz-checksum-sha256"},
			VerifyTrailerChecksum: true,
		})
		_, err := io.ReadAll(dec)
		if !errors.Is(err, ErrMissingExpectedTrailer) {
			t.Fatalf("err = %v, want ErrMissingExpectedTrailer", err)
		}
	})

	t.Run("missing_chunk_signature", func(t *testing.T) {
		wire := buildChunkedStream([][]byte{payload}, false, nil)
		dec := NewAWSChunkedDecoder(bytes.NewReader(wire), AWSChunkedOptions{
			ExpectedDecodedLength:  -1,
			RequireChunkSignatures: true,
		})
		_, err := io.ReadAll(dec)
		if !errors.Is(err, ErrChunkSignatureRequired) {
			t.Fatalf("err = %v, want ErrChunkSignatureRequired", err)
		}
	})

	t.Run("bare_lf_rejected", func(t *testing.T) {
		dec := NewAWSChunkedDecoder(strings.NewReader("5\nhello\n0\n\n"), AWSChunkedOptions{ExpectedDecodedLength: -1})
		_, err := io.ReadAll(dec)
		if !errors.Is(err, ErrInvalidAWSChunked) {
			t.Fatalf("err = %v, want ErrInvalidAWSChunked", err)
		}
	})
}

func TestAWSChunkedDecoderAdversarialHardening(t *testing.T) {
	payload := []byte("hello")

	t.Run("duplicate_checksum_trailer_rejected", func(t *testing.T) {
		validSHA := ChecksumSHA256Base64(payload)
		wire := fmt.Sprintf(
			"5\r\nhello\r\n0\r\nx-amz-checksum-sha256:%s\r\nx-amz-checksum-sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\r\n\r\n",
			validSHA,
		)
		dec := NewAWSChunkedDecoder(strings.NewReader(wire), AWSChunkedOptions{
			ExpectedDecodedLength: 5,
			ExpectedTrailers:      []string{"x-amz-checksum-sha256"},
			VerifyTrailerChecksum: true,
		})
		if _, err := io.ReadAll(dec); !errors.Is(err, ErrInvalidAWSChunked) {
			t.Fatalf("duplicate checksum trailer err = %v, want ErrInvalidAWSChunked", err)
		}
	})

	t.Run("undeclared_tampered_checksum_trailer_rejected", func(t *testing.T) {
		wireA := fmt.Sprintf(
			"5\r\nhello\r\n0\r\nx-amz-checksum-crc32c:%s\r\nx-amz-checksum-sha256:TAMPERED_INVALID_BASE64==\r\n\r\n",
			ChecksumCRC32CBase64(payload),
		)
		decA := NewAWSChunkedDecoder(strings.NewReader(wireA), AWSChunkedOptions{
			ExpectedDecodedLength: 5,
			ExpectedTrailers:      []string{"x-amz-checksum-crc32c"},
			VerifyTrailerChecksum: true,
		})
		if _, err := io.ReadAll(decA); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("undeclared tampered sha256 err = %v, want ErrChecksumMismatch", err)
		}

		wireB := "5\r\nhello\r\n0\r\nx-amz-custom:ok\r\nx-amz-checksum-crc32:INVALID_CRC==\r\n\r\n"
		decB := NewAWSChunkedDecoder(strings.NewReader(wireB), AWSChunkedOptions{
			ExpectedDecodedLength: 5,
			ExpectedTrailers:      []string{"x-amz-custom"},
			VerifyTrailerChecksum: true,
		})
		if _, err := io.ReadAll(decB); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("undeclared tampered crc32 err = %v, want ErrChecksumMismatch", err)
		}

		wireC := "5\r\nhello\r\n0\r\nx-amz-checksum-unknown:AAAA\r\n\r\n"
		decC := NewAWSChunkedDecoder(strings.NewReader(wireC), AWSChunkedOptions{
			ExpectedDecodedLength: 5,
			VerifyTrailerChecksum: true,
		})
		if _, err := io.ReadAll(decC); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("unsupported checksum trailer err = %v, want ErrChecksumMismatch", err)
		}
	})

	t.Run("trailing_garbage_after_final_chunk_rejected", func(t *testing.T) {
		wire := "5\r\nhello\r\n0\r\n\r\nSMUGGLED_TRAILING_GARBAGE"
		dec := NewAWSChunkedDecoder(strings.NewReader(wire), AWSChunkedOptions{
			ExpectedDecodedLength: 5,
		})
		if _, err := io.ReadAll(dec); !errors.Is(err, ErrInvalidAWSChunked) {
			t.Fatalf("trailing garbage err = %v, want ErrInvalidAWSChunked", err)
		}
	})

	t.Run("non_rfc_leading_plus_rejected", func(t *testing.T) {
		dec := NewAWSChunkedDecoder(strings.NewReader("+5\r\nhello\r\n0\r\n\r\n"), AWSChunkedOptions{
			ExpectedDecodedLength: -1,
		})
		if _, err := io.ReadAll(dec); !errors.Is(err, ErrInvalidAWSChunked) {
			t.Fatalf("leading '+' chunk size err = %v, want ErrInvalidAWSChunked", err)
		}

		req := httptest.NewRequest(http.MethodPut, "/b/k", nil)
		req.Header.Set("x-amz-content-sha256", ContentSHA256StreamingUnsignedTrailer)
		req.Header.Set("x-amz-decoded-content-length", "+5")
		if _, err := AWSChunkedOptionsFromRequest(req); !errors.Is(err, ErrInvalidAWSChunked) {
			t.Fatalf("leading '+' decoded-content-length err = %v, want ErrInvalidAWSChunked", err)
		}
	})

	t.Run("sigv4a_ecdsa_chunk_signature_length_supported", func(t *testing.T) {
		ecdsaSig := strings.Repeat("ab", 72) // 144 hex chars (typical P-256 DER hex length)
		wire := fmt.Sprintf("5;chunk-signature=%s\r\nhello\r\n0;chunk-signature=%s\r\n\r\n", ecdsaSig, ecdsaSig)

		req := httptest.NewRequest(http.MethodPut, "/b/k", nil)
		req.Header.Set("x-amz-content-sha256", ContentSHA256StreamingECDSA)
		req.Header.Set("x-amz-decoded-content-length", "5")
		opts, err := AWSChunkedOptionsFromRequest(req)
		if err != nil {
			t.Fatalf("AWSChunkedOptionsFromRequest(ECDSA) err: %v", err)
		}
		dec := NewAWSChunkedDecoder(strings.NewReader(wire), opts)
		got, err := io.ReadAll(dec)
		if err != nil || string(got) != "hello" {
			t.Fatalf("ECDSA stream decoded=(%q, %v), want (\"hello\", nil)", string(got), err)
		}

		// HMAC mode must still strictly require 64 hex chars.
		hmacDec := NewAWSChunkedDecoder(strings.NewReader(wire), AWSChunkedOptions{
			ExpectedDecodedLength:  5,
			RequireChunkSignatures: true,
		})
		if _, err := io.ReadAll(hmacDec); !errors.Is(err, ErrChunkSignatureRequired) {
			t.Fatalf("HMAC mode accepted 144-hex ECDSA signature: err = %v, want ErrChunkSignatureRequired", err)
		}
	})

	t.Run("chunk_size_whitespace_and_bare_cr_rejected", func(t *testing.T) {
		sig := strings.Repeat("a", 64)
		cases := []struct {
			name string
			wire string
		}{
			{"leading_space_size", " 5\r\nhello\r\n0\r\n\r\n"},
			{"trailing_space_size", "5 \r\nhello\r\n0\r\n\r\n"},
			{"leading_tab_size", "\t5\r\nhello\r\n0\r\n\r\n"},
			{"leading_space_before_semi", fmt.Sprintf(" 5;chunk-signature=%s\r\nhello\r\n0;chunk-signature=%s\r\n\r\n", sig, sig)},
			{"trailing_space_before_semi", fmt.Sprintf("5 ;chunk-signature=%s\r\nhello\r\n0;chunk-signature=%s\r\n\r\n", sig, sig)},
			{"bare_cr_in_chunk_size", "5\r\r\nhello\r\n0\r\n\r\n"},
			{"bare_cr_mid_chunk_size", "5\rx\r\nhello\r\n0\r\n\r\n"},
			{"bare_cr_in_trailer", fmt.Sprintf("5\r\nhello\r\n0\r\nx-amz-checksum-crc32:%s\r\r\n\r\n", ChecksumCRC32Base64(payload))},
			{"duplicate_chunk_signature", fmt.Sprintf("5;chunk-signature=%s;chunk-signature=%s\r\nhello\r\n0;chunk-signature=%s\r\n\r\n", sig, strings.Repeat("b", 64), sig)},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dec := NewAWSChunkedDecoder(strings.NewReader(tc.wire), AWSChunkedOptions{
					ExpectedDecodedLength: -1,
					VerifyTrailerChecksum: true,
				})
				if _, err := io.ReadAll(dec); !errors.Is(err, ErrInvalidAWSChunked) {
					t.Fatalf("%s: err = %v, want ErrInvalidAWSChunked", tc.name, err)
				}
			})
		}
	})
}

func TestAWSChunkedMultiMiBStreaming(t *testing.T) {
	// Stream 4 MiB in 64 KiB chunks verifying O(1) incremental CRC32C verification.
	chunk := bytes.Repeat([]byte("A"), 64*1024)
	const numChunks = 64
	var full bytes.Buffer
	chunks := make([][]byte, numChunks)
	for i := 0; i < numChunks; i++ {
		chunks[i] = chunk
		full.Write(chunk)
	}
	wire := buildChunkedStream(chunks, false, map[string]string{
		"x-amz-checksum-crc32c": ChecksumCRC32CBase64(full.Bytes()),
	})
	dec := NewAWSChunkedDecoder(bytes.NewReader(wire), AWSChunkedOptions{
		ExpectedDecodedLength: int64(full.Len()),
		ExpectedTrailers:      []string{"x-amz-checksum-crc32c"},
		VerifyTrailerChecksum: true,
	})
	n, err := io.Copy(io.Discard, dec)
	if err != nil {
		t.Fatalf("streaming copy err: %v", err)
	}
	if n != int64(full.Len()) {
		t.Fatalf("copied %d bytes, want %d", n, full.Len())
	}
}

func FuzzAWSChunkedDecoder(f *testing.F) {
	f.Add(buildChunkedStream([][]byte{[]byte("hello")}, false, nil))
	f.Add(buildChunkedStream([][]byte{[]byte("abc")}, true, map[string]string{"x-amz-checksum-crc32": ChecksumCRC32Base64([]byte("abc"))}))
	f.Add([]byte("0\r\n\r\n"))
	f.Add([]byte("zzzz\r\n"))

	f.Fuzz(func(t *testing.T, data []byte) {
		dec := NewAWSChunkedDecoder(bytes.NewReader(data), AWSChunkedOptions{
			ExpectedDecodedLength: -1,
			VerifyTrailerChecksum: true,
			MaxChunkSize:          1 << 20,
		})
		_, _ = io.Copy(io.Discard, io.LimitReader(dec, 2<<20))
	})
}
