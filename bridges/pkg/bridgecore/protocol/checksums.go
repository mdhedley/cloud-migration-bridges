package protocol

import (
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"hash"
	"hash/crc32"
	"hash/crc64"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
)

// CRC64NVMEPoly is the reflected Rocksoft / NVMe CRC-64 polynomial
// (normal 0xAD93D23594C93659, reflected 0x9A6C9329AC4BC9B5, init ^0, refin/refout true, xorout ^0).
//
// Both AWS S3 CRC64NVME (8-byte Big-Endian Base64) and Azure Storage
// x-ms-content-crc64 (8-byte Little-Endian Base64) use this exact polynomial.
const CRC64NVMEPoly uint64 = 0x9A6C9329AC4BC9B5

var (
	crc32CastagnoliTable = crc32.MakeTable(crc32.Castagnoli)
	crc64NVMETable       = crc64.MakeTable(CRC64NVMEPoly)
)

// ChecksumAlgorithm enumerates supported wire checksum algorithms.
type ChecksumAlgorithm string

const (
	ChecksumCRC32      ChecksumAlgorithm = "CRC32"
	ChecksumCRC32C     ChecksumAlgorithm = "CRC32C"
	ChecksumCRC64NVME  ChecksumAlgorithm = "CRC64NVME"
	ChecksumAzureCRC64 ChecksumAlgorithm = "AZURE_CRC64"
	ChecksumMD5        ChecksumAlgorithm = "MD5"
	ChecksumSHA1       ChecksumAlgorithm = "SHA1"
	ChecksumSHA256     ChecksumAlgorithm = "SHA256"
)

// ParseChecksumHeaderName maps an AWS or Azure checksum header/trailer name
// (case-insensitive) to its ChecksumAlgorithm.
func ParseChecksumHeaderName(name string) (ChecksumAlgorithm, bool) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "x-amz-checksum-crc32":
		return ChecksumCRC32, true
	case "x-amz-checksum-crc32c":
		return ChecksumCRC32C, true
	case "x-amz-checksum-crc64nvme":
		return ChecksumCRC64NVME, true
	case "x-ms-content-crc64":
		return ChecksumAzureCRC64, true
	case "content-md5", "x-ms-blob-content-md5":
		return ChecksumMD5, true
	case "x-amz-checksum-sha1":
		return ChecksumSHA1, true
	case "x-amz-checksum-sha256":
		return ChecksumSHA256, true
	default:
		return "", false
	}
}

// NewChecksumHash creates a streaming hash.Hash for the requested algorithm.
func NewChecksumHash(algo ChecksumAlgorithm) (hash.Hash, bool) {
	switch algo {
	case ChecksumCRC32:
		return crc32.NewIEEE(), true
	case ChecksumCRC32C:
		return crc32.New(crc32CastagnoliTable), true
	case ChecksumCRC64NVME, ChecksumAzureCRC64:
		return crc64.New(crc64NVMETable), true
	case ChecksumMD5:
		return md5.New(), true
	case ChecksumSHA1:
		return sha1.New(), true
	case ChecksumSHA256:
		return sha256.New(), true
	default:
		return nil, false
	}
}

// CRC32IEEE computes the IEEE 802.3 CRC-32 of data.
func CRC32IEEE(data []byte) uint32 {
	return crc32.ChecksumIEEE(data)
}

// FormatAWSCrc32Header formats an IEEE CRC-32 checksum as the unsigned decimal
// string expected by DynamoDB/AWS SDK x-amz-crc32 headers.
func FormatAWSCrc32Header(sum uint32) string {
	return strconv.FormatUint(uint64(sum), 10)
}

// ChecksumCRC32Base64 returns the Base64-encoded 4-byte Big-Endian IEEE CRC-32
// used by AWS S3 x-amz-checksum-crc32.
func ChecksumCRC32Base64(data []byte) string {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], CRC32IEEE(data))
	return base64.StdEncoding.EncodeToString(b[:])
}

// CRC32C computes the Castagnoli CRC-32C of data (matches GCS ObjectAttrs.CRC32C).
func CRC32C(data []byte) uint32 {
	return crc32.Checksum(data, crc32CastagnoliTable)
}

// ChecksumCRC32CBase64 returns the Base64-encoded 4-byte Big-Endian CRC-32C
// used by AWS S3 x-amz-checksum-crc32c.
func ChecksumCRC32CBase64(data []byte) string {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], CRC32C(data))
	return base64.StdEncoding.EncodeToString(b[:])
}

// CRC64NVME computes the 64-bit Rocksoft/NVMe CRC-64 (poly 0x9A6C9329AC4BC9B5).
func CRC64NVME(data []byte) uint64 {
	return crc64.Checksum(data, crc64NVMETable)
}

// ChecksumCRC64NVMEBase64 returns the Base64-encoded 8-byte Big-Endian CRC64NVME
// used by AWS S3 x-amz-checksum-crc64nvme.
func ChecksumCRC64NVMEBase64(data []byte) string {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], CRC64NVME(data))
	return base64.StdEncoding.EncodeToString(b[:])
}

// ChecksumAzureCRC64Base64 returns the Base64-encoded 8-byte Little-Endian CRC64
// used by Azure Storage x-ms-content-crc64.
func ChecksumAzureCRC64Base64(data []byte) string {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], CRC64NVME(data))
	return base64.StdEncoding.EncodeToString(b[:])
}

// ChecksumMD5Base64 returns the Base64-encoded 16-byte MD5 digest used by
// Content-MD5 and Azure x-ms-blob-content-md5.
func ChecksumMD5Base64(data []byte) string {
	sum := md5.Sum(data)
	return base64.StdEncoding.EncodeToString(sum[:])
}

// ChecksumMD5Hex returns the lowercase 32-char hexadecimal MD5 digest used by
// SQS MD5OfMessageBody and S3 single-part ETags.
func ChecksumMD5Hex(data []byte) string {
	sum := md5.Sum(data)
	return hex.EncodeToString(sum[:])
}

// ChecksumSHA1Base64 returns the Base64-encoded 20-byte SHA-1 digest used by
// AWS S3 x-amz-checksum-sha1.
func ChecksumSHA1Base64(data []byte) string {
	sum := sha1.Sum(data)
	return base64.StdEncoding.EncodeToString(sum[:])
}

// ChecksumSHA256Base64 returns the Base64-encoded 32-byte SHA-256 digest used by
// AWS S3 x-amz-checksum-sha256.
func ChecksumSHA256Base64(data []byte) string {
	sum := sha256.Sum256(data)
	return base64.StdEncoding.EncodeToString(sum[:])
}

// ChecksumSHA256Hex returns the lowercase 64-char hexadecimal SHA-256 digest
// used by AWS SigV4 x-amz-content-sha256.
func ChecksumSHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// SQSMessageAttribute represents a single AWS SQS message attribute value for
// canonical MD5OfMessageAttributes computation.
type SQSMessageAttribute struct {
	DataType    string
	StringValue string
	BinaryValue []byte
}

func isInternalSQSAttribute(name string) bool {
	lower := strings.ToLower(name)
	return strings.HasPrefix(lower, "googclient_") ||
		strings.HasPrefix(lower, "_bridge_") ||
		strings.HasPrefix(lower, "x-bridge-") ||
		strings.HasPrefix(lower, "_t.") ||
		strings.HasPrefix(lower, "_sqs_") ||
		strings.HasPrefix(lower, "_dedup_id") ||
		strings.HasPrefix(lower, "_dlq_") ||
		lower == "ce-actorsubject"
}

// SQSMessageAttributesMD5 computes the canonical AWS SQS MD5OfMessageAttributes
// lowercase hex digest across user attributes sorted in ascending UTF-8 byte
// order, excluding internal bridge attributes (googclient_*, _bridge_*,
// x-bridge-*, _t.*, _sqs_*, _dedup_id*, _dlq_*, ce-actorsubject).
//
// Returns "" if no user attributes remain after filtering (per AWS wire spec,
// MD5OfMessageAttributes is omitted when empty).
func SQSMessageAttributesMD5(attrs map[string]SQSMessageAttribute) string {
	if len(attrs) == 0 {
		return ""
	}
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		if !isInternalSQSAttribute(k) {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return ""
	}
	slices.Sort(keys)

	h := md5.New()
	var lenBuf [4]byte
	writeLP := func(b []byte) {
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(b)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write(b)
	}

	for _, name := range keys {
		attr := attrs[name]
		writeLP([]byte(name))
		writeLP([]byte(attr.DataType))

		if strings.HasPrefix(attr.DataType, "Binary") {
			_, _ = h.Write([]byte{0x02})
			writeLP(attr.BinaryValue)
		} else {
			// "String", "Number", and custom suffixes such as "String.json" / "Number.float"
			_, _ = h.Write([]byte{0x01})
			writeLP([]byte(attr.StringValue))
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

// HashingReader wraps an io.Reader and computes one or more ChecksumAlgorithms
// incrementally in O(1) memory as bytes are read.
type HashingReader struct {
	r         io.Reader
	hashes    map[ChecksumAlgorithm]hash.Hash
	bytesRead atomic.Int64
}

// NewHashingReader constructs a streaming HashingReader for the requested algorithms.
// Unrecognized algorithms are ignored.
func NewHashingReader(r io.Reader, algos ...ChecksumAlgorithm) *HashingReader {
	hs := make(map[ChecksumAlgorithm]hash.Hash, len(algos))
	for _, a := range algos {
		if _, exists := hs[a]; exists {
			continue
		}
		if h, ok := NewChecksumHash(a); ok {
			hs[a] = h
		}
	}
	return &HashingReader{
		r:      r,
		hashes: hs,
	}
}

// Read reads from the underlying reader and feeds all configured hashers.
func (hr *HashingReader) Read(p []byte) (int, error) {
	n, err := hr.r.Read(p)
	if n > 0 {
		hr.bytesRead.Add(int64(n))
		chunk := p[:n]
		for _, h := range hr.hashes {
			_, _ = h.Write(chunk)
		}
	}
	return n, err
}

// BytesRead returns the total number of bytes streamed through the reader so far.
func (hr *HashingReader) BytesRead() int64 {
	return hr.bytesRead.Load()
}

// SumBytes returns the wire-ordered raw digest bytes for algo.
// For ChecksumAzureCRC64 the 8-byte digest is returned in Little-Endian order;
// all other CRC algorithms use Big-Endian order.
func (hr *HashingReader) SumBytes(algo ChecksumAlgorithm) ([]byte, bool) {
	h, ok := hr.hashes[algo]
	if !ok {
		return nil, false
	}
	if algo == ChecksumAzureCRC64 {
		if h64, ok := h.(hash.Hash64); ok {
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], h64.Sum64())
			return b[:], true
		}
	}
	return h.Sum(nil), true
}

// SumBase64 returns the Base64-encoded wire digest for algo.
func (hr *HashingReader) SumBase64(algo ChecksumAlgorithm) (string, bool) {
	raw, ok := hr.SumBytes(algo)
	if !ok {
		return "", false
	}
	return base64.StdEncoding.EncodeToString(raw), true
}

// SumHex returns the lowercase hexadecimal digest for algo.
func (hr *HashingReader) SumHex(algo ChecksumAlgorithm) (string, bool) {
	raw, ok := hr.SumBytes(algo)
	if !ok {
		return "", false
	}
	return hex.EncodeToString(raw), true
}

// SumUint32 returns the uint32 checksum for 32-bit CRC algorithms (CRC32, CRC32C).
func (hr *HashingReader) SumUint32(algo ChecksumAlgorithm) (uint32, bool) {
	h, ok := hr.hashes[algo]
	if !ok {
		return 0, false
	}
	h32, ok := h.(hash.Hash32)
	if !ok {
		return 0, false
	}
	return h32.Sum32(), true
}
