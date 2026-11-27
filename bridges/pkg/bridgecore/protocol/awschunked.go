package protocol

import (
	"bufio"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// x-amz-content-sha256 streaming payload modes defined by AWS S3.
const (
	ContentSHA256StreamingHMAC                  = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	ContentSHA256StreamingHMACTrailer           = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
	ContentSHA256StreamingUnsignedTrailer       = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
	ContentSHA256StreamingECDSA                 = "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD"
	ContentSHA256StreamingECDSATrailer          = "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER"
	ContentSHA256UnsignedPayload                = "UNSIGNED-PAYLOAD"
	DefaultAWSChunkedMaxChunkSize         int64 = 64 << 20 // 64 MiB
	maxChunkHeaderLineBytes                     = 4096
	maxTrailerLines                             = 64
)

var (
	// ErrInvalidAWSChunked indicates malformed aws-chunked framing syntax.
	ErrInvalidAWSChunked = errors.New("protocol: malformed aws-chunked stream")
	// ErrDecodedLengthMismatch indicates decoded bytes != x-amz-decoded-content-length.
	ErrDecodedLengthMismatch = errors.New("protocol: aws-chunked decoded content length mismatch")
	// ErrChecksumMismatch indicates a trailing checksum did not match decoded data.
	ErrChecksumMismatch = errors.New("protocol: aws-chunked trailing checksum mismatch")
	// ErrMissingExpectedTrailer indicates a trailer declared in x-amz-trailer was absent.
	ErrMissingExpectedTrailer = errors.New("protocol: aws-chunked missing declared trailer")
	// ErrChunkSignatureRequired indicates a chunk lacked a valid 64-hex chunk-signature.
	ErrChunkSignatureRequired = errors.New("protocol: aws-chunked missing or invalid chunk-signature")
)

// IsStreamingContentSHA256 reports whether the x-amz-content-sha256 header value
// selects aws-chunked streaming framing.
func IsStreamingContentSHA256(val string) bool {
	switch strings.ToUpper(strings.TrimSpace(val)) {
	case ContentSHA256StreamingHMAC,
		ContentSHA256StreamingHMACTrailer,
		ContentSHA256StreamingUnsignedTrailer,
		ContentSHA256StreamingECDSA,
		ContentSHA256StreamingECDSATrailer:
		return true
	default:
		return false
	}
}

// RequiresChunkSignatures reports whether an x-amz-content-sha256 mode requires
// per-chunk ;chunk-signature= parameters.
func RequiresChunkSignatures(contentSHA256 string) bool {
	switch strings.ToUpper(strings.TrimSpace(contentSHA256)) {
	case ContentSHA256StreamingHMAC,
		ContentSHA256StreamingHMACTrailer,
		ContentSHA256StreamingECDSA,
		ContentSHA256StreamingECDSATrailer:
		return true
	default:
		return false
	}
}

func isECDSAStreamingMode(contentSHA256 string) bool {
	switch strings.ToUpper(strings.TrimSpace(contentSHA256)) {
	case ContentSHA256StreamingECDSA,
		ContentSHA256StreamingECDSATrailer:
		return true
	default:
		return false
	}
}

// IsAWSChunkedRequest reports whether an HTTP request uses aws-chunked transfer framing.
func IsAWSChunkedRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	if IsStreamingContentSHA256(r.Header.Get("x-amz-content-sha256")) {
		return true
	}
	for _, v := range r.Header.Values("Content-Encoding") {
		for _, tok := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(tok), "aws-chunked") {
				return true
			}
		}
	}
	return false
}

// StripAWSChunkedEncoding removes all "aws-chunked" tokens (case-insensitive)
// from a comma-separated Content-Encoding header value, preserving remaining
// encodings such as "gzip" or "br".
func StripAWSChunkedEncoding(headerVal string) string {
	if strings.TrimSpace(headerVal) == "" {
		return ""
	}
	parts := strings.Split(headerVal, ",")
	kept := make([]string, 0, len(parts))
	for _, p := range parts {
		tok := strings.TrimSpace(p)
		if tok == "" || strings.EqualFold(tok, "aws-chunked") {
			continue
		}
		kept = append(kept, tok)
	}
	return strings.Join(kept, ", ")
}

// ChunkSignatureHook is invoked when each aws-chunked chunk finishes (including
// the final 0-byte chunk with SHA-256 of empty bytes) so an external verifier
// such as bridgecore/auth can validate rolling SigV4 chunk signatures in O(1) RAM.
type ChunkSignatureHook func(chunkIndex int, chunkSHA256 [32]byte, chunkSignature string) error

// TrailerSignatureHook is invoked after all trailers are parsed at EOF so an
// external verifier can validate x-amz-trailer-signature.
type TrailerSignatureHook func(trailers http.Header, trailerSignature string) error

// AWSChunkedOptions configures an AWSChunkedDecoder.
type AWSChunkedOptions struct {
	// ExpectedDecodedLength enforces exact decoded byte count when >= 0.
	// Set to -1 to disable length verification.
	ExpectedDecodedLength int64
	// RequireChunkSignatures rejects any chunk missing a valid chunk-signature.
	RequireChunkSignatures bool
	// AllowECDSAChunkSignatures permits SigV4A ECDSA-P256 hex chunk signatures
	// (even-length 64..256 hex chars) in addition to 64-hex HMAC-SHA256 signatures.
	AllowECDSAChunkSignatures bool
	// ExpectedTrailers lists lowercased header names declared via x-amz-trailer.
	ExpectedTrailers []string
	// VerifyTrailerChecksum enables streaming verification of trailing checksum headers.
	VerifyTrailerChecksum bool
	// MaxChunkSize bounds the declared size of any single chunk (default 64 MiB).
	MaxChunkSize int64
	// OnChunk is an optional rolling signature verification callback.
	OnChunk ChunkSignatureHook
	// OnTrailers is an optional trailing signature verification callback.
	OnTrailers TrailerSignatureHook
}

// AWSChunkedOptionsFromRequest builds AWSChunkedOptions from an inbound HTTP
// request's x-amz-content-sha256, x-amz-decoded-content-length, and x-amz-trailer headers.
func AWSChunkedOptionsFromRequest(r *http.Request) (AWSChunkedOptions, error) {
	opts := AWSChunkedOptions{
		ExpectedDecodedLength: -1,
		VerifyTrailerChecksum: true,
		MaxChunkSize:          DefaultAWSChunkedMaxChunkSize,
	}
	if r == nil {
		return opts, nil
	}
	shaHeader := strings.TrimSpace(r.Header.Get("x-amz-content-sha256"))
	opts.RequireChunkSignatures = RequiresChunkSignatures(shaHeader)
	opts.AllowECDSAChunkSignatures = isECDSAStreamingMode(shaHeader)

	if decLen := strings.TrimSpace(r.Header.Get("x-amz-decoded-content-length")); decLen != "" {
		if !isStrictASCIIDigits(decLen) {
			return opts, fmt.Errorf("%w: invalid x-amz-decoded-content-length %q", ErrInvalidAWSChunked, decLen)
		}
		n, err := strconv.ParseInt(decLen, 10, 64)
		if err != nil || n < 0 {
			return opts, fmt.Errorf("%w: invalid x-amz-decoded-content-length %q", ErrInvalidAWSChunked, decLen)
		}
		opts.ExpectedDecodedLength = n
	}

	for _, raw := range r.Header.Values("x-amz-trailer") {
		for _, tok := range strings.Split(raw, ",") {
			t := strings.ToLower(strings.TrimSpace(tok))
			if t != "" {
				opts.ExpectedTrailers = append(opts.ExpectedTrailers, t)
			}
		}
	}
	return opts, nil
}

type chunkedState int

const (
	chunkedReadHeader chunkedState = iota
	chunkedReadData
	chunkedDone
)

// AWSChunkedDecoder is an O(1)-memory streaming io.Reader for AWS S3
// aws-chunked bodies across all four x-amz-content-sha256 streaming modes.
type AWSChunkedDecoder struct {
	br       *bufio.Reader
	opts     AWSChunkedOptions
	state    chunkedState
	err      error
	rem      int64
	decoded  int64
	chunkIdx int
	chunkSig string
	chunkSHA hash.Hash
	hashes   map[ChecksumAlgorithm]hash.Hash
	trailers http.Header
}

// NewAWSChunkedDecoder constructs a streaming aws-chunked decoder over r.
func NewAWSChunkedDecoder(r io.Reader, opts AWSChunkedOptions) *AWSChunkedDecoder {
	if opts.MaxChunkSize <= 0 {
		opts.MaxChunkSize = DefaultAWSChunkedMaxChunkSize
	}
	var br *bufio.Reader
	if existing, ok := r.(*bufio.Reader); ok {
		br = existing
	} else {
		br = bufio.NewReaderSize(r, 64*1024)
	}

	hashes := make(map[ChecksumAlgorithm]hash.Hash)
	if opts.VerifyTrailerChecksum {
		// Always track all 5 standard S3 checksum trailers in O(1) RAM (~400 B total)
		// so undeclared tampered x-amz-checksum-* trailers can never bypass verification.
		for _, algo := range []ChecksumAlgorithm{
			ChecksumCRC32, ChecksumCRC32C, ChecksumCRC64NVME, ChecksumSHA1, ChecksumSHA256,
		} {
			if h, ok := NewChecksumHash(algo); ok {
				hashes[algo] = h
			}
		}
		for _, name := range opts.ExpectedTrailers {
			if algo, ok := ParseChecksumHeaderName(name); ok {
				if _, exists := hashes[algo]; !exists {
					if h, ok := NewChecksumHash(algo); ok {
						hashes[algo] = h
					}
				}
			}
		}
	}

	return &AWSChunkedDecoder{
		br:       br,
		opts:     opts,
		state:    chunkedReadHeader,
		chunkSHA: sha256.New(),
		hashes:   hashes,
		trailers: make(http.Header),
	}
}

// Read streams decoded payload bytes in O(1) memory, verifying chunk framing,
// optional chunk signatures, decoded content length, and trailing checksums.
func (d *AWSChunkedDecoder) Read(p []byte) (int, error) {
	if d.err != nil {
		return 0, d.err
	}
	if len(p) == 0 {
		return 0, nil
	}

	for {
		switch d.state {
		case chunkedDone:
			return 0, io.EOF

		case chunkedReadHeader:
			size, sig, err := d.readChunkHeader()
			if err != nil {
				d.err = err
				return 0, err
			}
			d.chunkSig = sig
			d.chunkSHA.Reset()

			if size == 0 {
				if err := d.finishFinalChunk(); err != nil {
					d.err = err
					return 0, err
				}
				d.state = chunkedDone
				return 0, io.EOF
			}
			d.rem = size
			d.state = chunkedReadData

		case chunkedReadData:
			toRead := int64(len(p))
			if toRead > d.rem {
				toRead = d.rem
			}
			n, err := d.br.Read(p[:toRead])
			if n > 0 {
				chunk := p[:n]
				d.rem -= int64(n)
				d.decoded += int64(n)
				_, _ = d.chunkSHA.Write(chunk)
				for _, h := range d.hashes {
					_, _ = h.Write(chunk)
				}
			}
			if d.rem == 0 {
				if crlfErr := d.expectCRLF(); crlfErr != nil {
					d.err = crlfErr
					return n, crlfErr
				}
				if d.opts.OnChunk != nil {
					var sum [32]byte
					copy(sum[:], d.chunkSHA.Sum(nil))
					if hookErr := d.opts.OnChunk(d.chunkIdx, sum, d.chunkSig); hookErr != nil {
						d.err = hookErr
						return n, hookErr
					}
				}
				d.chunkIdx++
				d.state = chunkedReadHeader
				if n > 0 {
					return n, nil
				}
				continue
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					err = fmt.Errorf("%w: unexpected EOF inside chunk data", ErrInvalidAWSChunked)
				}
				d.err = err
				return n, err
			}
			if n > 0 {
				return n, nil
			}
		}
	}
}

func (d *AWSChunkedDecoder) readChunkHeader() (int64, string, error) {
	line, err := readStrictCRLFLine(d.br, maxChunkHeaderLineBytes)
	if err != nil {
		return 0, "", err
	}
	if line == "" {
		return 0, "", fmt.Errorf("%w: empty chunk header line", ErrInvalidAWSChunked)
	}

	sizePart := line
	sig := ""
	hasSig := false
	if semi := strings.IndexByte(line, ';'); semi >= 0 {
		sizePart = line[:semi]
		params := strings.Split(line[semi+1:], ";")
		for _, param := range params {
			param = strings.TrimSpace(param)
			if param == "" {
				continue
			}
			k, v, ok := strings.Cut(param, "=")
			if !ok {
				return 0, "", fmt.Errorf("%w: malformed chunk parameter %q", ErrInvalidAWSChunked, param)
			}
			if strings.EqualFold(strings.TrimSpace(k), "chunk-signature") {
				if hasSig {
					return 0, "", fmt.Errorf("%w: duplicate chunk-signature parameter", ErrInvalidAWSChunked)
				}
				hasSig = true
				sig = strings.TrimSpace(v)
				validSig := isValidHex(sig, 64)
				if !validSig && d.opts.AllowECDSAChunkSignatures {
					validSig = len(sig) >= 64 && len(sig) <= 256 && len(sig)%2 == 0 && isStrictASCIIHex(sig)
				}
				if !validSig {
					return 0, "", fmt.Errorf("%w: invalid chunk-signature format", ErrChunkSignatureRequired)
				}
			}
		}
	}

	if d.opts.RequireChunkSignatures && sig == "" {
		return 0, "", fmt.Errorf("%w: chunk %d missing chunk-signature", ErrChunkSignatureRequired, d.chunkIdx)
	}

	if !isStrictASCIIHex(sizePart) {
		return 0, "", fmt.Errorf("%w: invalid hex chunk size %q", ErrInvalidAWSChunked, sizePart)
	}
	size, err := strconv.ParseInt(sizePart, 16, 64)
	if err != nil || size < 0 {
		return 0, "", fmt.Errorf("%w: invalid hex chunk size %q", ErrInvalidAWSChunked, sizePart)
	}
	if size > d.opts.MaxChunkSize {
		return 0, "", fmt.Errorf("%w: chunk size %d exceeds max %d", ErrInvalidAWSChunked, size, d.opts.MaxChunkSize)
	}
	return size, sig, nil
}

func (d *AWSChunkedDecoder) expectCRLF() error {
	var crlf [2]byte
	if _, err := io.ReadFull(d.br, crlf[:]); err != nil {
		return fmt.Errorf("%w: missing CRLF after chunk payload: %v", ErrInvalidAWSChunked, err)
	}
	if crlf[0] != '\r' || crlf[1] != '\n' {
		return fmt.Errorf("%w: expected CRLF after chunk payload", ErrInvalidAWSChunked)
	}
	return nil
}

func (d *AWSChunkedDecoder) finishFinalChunk() error {
	if d.opts.OnChunk != nil {
		emptySum := sha256.Sum256(nil)
		if err := d.opts.OnChunk(d.chunkIdx, emptySum, d.chunkSig); err != nil {
			return err
		}
	}
	d.chunkIdx++

	// Read trailer lines until empty line (\r\n).
	for i := 0; i < maxTrailerLines; i++ {
		line, err := readStrictCRLFLine(d.br, maxChunkHeaderLineBytes)
		if err != nil {
			return fmt.Errorf("%w: reading trailers: %v", ErrInvalidAWSChunked, err)
		}
		if line == "" {
			break
		}
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			return fmt.Errorf("%w: malformed trailer line %q", ErrInvalidAWSChunked, line)
		}
		key := strings.ToLower(strings.TrimSpace(k))
		if key == "" {
			return fmt.Errorf("%w: empty trailer key", ErrInvalidAWSChunked)
		}
		d.trailers.Add(key, strings.TrimSpace(v))
		if i == maxTrailerLines-1 {
			return fmt.Errorf("%w: too many trailer headers", ErrInvalidAWSChunked)
		}
	}

	// Reject any trailing garbage bytes after the final terminating CRLF.
	if _, err := d.br.ReadByte(); err != io.EOF {
		if err == nil {
			return fmt.Errorf("%w: trailing bytes after final chunk", ErrInvalidAWSChunked)
		}
		return fmt.Errorf("%w: reading EOF after final chunk: %v", ErrInvalidAWSChunked, err)
	}

	if d.opts.ExpectedDecodedLength >= 0 && d.decoded != d.opts.ExpectedDecodedLength {
		return fmt.Errorf("%w: got %d bytes, expected %d", ErrDecodedLengthMismatch, d.decoded, d.opts.ExpectedDecodedLength)
	}

	// Verify all expected trailers are present.
	for _, expected := range d.opts.ExpectedTrailers {
		if d.trailers.Get(expected) == "" {
			return fmt.Errorf("%w: %s", ErrMissingExpectedTrailer, expected)
		}
	}

	// Verify trailing checksums against incrementally computed hashes.
	if d.opts.VerifyTrailerChecksum {
		for k, vals := range d.trailers {
			lowerK := strings.ToLower(k)
			algo, ok := ParseChecksumHeaderName(lowerK)
			if !ok {
				if strings.HasPrefix(lowerK, "x-amz-checksum-") {
					return fmt.Errorf("%w: unsupported checksum trailer %s", ErrChecksumMismatch, lowerK)
				}
				continue
			}
			if len(vals) != 1 {
				return fmt.Errorf("%w: duplicate checksum trailer %s (%d values)", ErrInvalidAWSChunked, lowerK, len(vals))
			}
			computed, ok := d.Checksum(algo)
			if !ok {
				return fmt.Errorf("%w: unverified checksum trailer %s", ErrChecksumMismatch, lowerK)
			}
			expected := strings.TrimSpace(vals[0])
			if expected != computed {
				return fmt.Errorf("%w: %s mismatch: got %q, computed %q", ErrChecksumMismatch, lowerK, expected, computed)
			}
		}
	}

	if d.opts.OnTrailers != nil {
		trailerSig := d.trailers.Get("x-amz-trailer-signature")
		if err := d.opts.OnTrailers(d.Trailers(), trailerSig); err != nil {
			return err
		}
	}

	return nil
}

// Trailers returns a cloned copy of the parsed trailing headers (lowercase keys
// accessible via standard http.Header canonical lookup).
func (d *AWSChunkedDecoder) Trailers() http.Header {
	return d.trailers.Clone()
}

// DecodedBytes returns the total number of decoded payload bytes read so far.
func (d *AWSChunkedDecoder) DecodedBytes() int64 {
	return d.decoded
}

// Checksum returns the Base64-encoded checksum computed over the decoded stream
// for algo, if tracked.
func (d *AWSChunkedDecoder) Checksum(algo ChecksumAlgorithm) (string, bool) {
	h, ok := d.hashes[algo]
	if !ok {
		return "", false
	}
	if algo == ChecksumAzureCRC64 {
		if h64, ok := h.(hash.Hash64); ok {
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], h64.Sum64())
			return base64.StdEncoding.EncodeToString(b[:]), true
		}
	}
	return base64.StdEncoding.EncodeToString(h.Sum(nil)), true
}

// readStrictCRLFLine reads a line terminated strictly by \r\n (rejecting bare \n
// and bare \r) and enforces a maximum byte length to prevent unbounded memory growth.
func readStrictCRLFLine(br *bufio.Reader, maxLen int) (string, error) {
	buf := make([]byte, 0, 128)
	for {
		b, err := br.ReadByte()
		if err != nil {
			return "", fmt.Errorf("%w: %v", ErrInvalidAWSChunked, err)
		}
		if b == '\r' {
			next, err := br.ReadByte()
			if err != nil {
				return "", fmt.Errorf("%w: bare CR before %v", ErrInvalidAWSChunked, err)
			}
			if next != '\n' {
				return "", fmt.Errorf("%w: bare CR without LF", ErrInvalidAWSChunked)
			}
			return string(buf), nil
		}
		if b == '\n' {
			return "", fmt.Errorf("%w: bare LF without CR", ErrInvalidAWSChunked)
		}
		buf = append(buf, b)
		if len(buf) > maxLen {
			return "", fmt.Errorf("%w: header/trailer line exceeds %d bytes", ErrInvalidAWSChunked, maxLen)
		}
	}
}

func isValidHex(s string, exactLen int) bool {
	if len(s) != exactLen {
		return false
	}
	return isStrictASCIIHex(s)
}

func isStrictASCIIHex(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func isStrictASCIIDigits(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
