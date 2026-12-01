package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"net/http"
	"sort"
	"strings"
	"sync"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// emptySHA256Hex is the SHA-256 hex digest of an empty byte slice.
const emptySHA256Hex = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// StreamingSigV4Verifier validates rolling per-chunk and trailing signatures
// for S3 aws-chunked streaming payloads (STREAMING-AWS4-HMAC-SHA256-PAYLOAD
// and STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER) in O(1) memory.
type StreamingSigV4Verifier struct {
	mu               sync.Mutex
	signingKey       []byte
	amzDate          string
	scope            string
	prevSig          string
	requireTrailers  bool
	declaredTrailers map[string]struct{}
	chunkCount       int
}

// NewStreamingSigV4Verifier constructs a StreamingSigV4Verifier seeded with the
// verified request seed signature and derived kSigning key.
func NewStreamingSigV4Verifier(
	signingKey []byte,
	amzDate, scope, seedSig string,
	requireTrailers bool,
	declaredTrailers []string,
) *StreamingSigV4Verifier {
	decl := make(map[string]struct{}, len(declaredTrailers))
	for _, t := range declaredTrailers {
		if k := strings.ToLower(strings.TrimSpace(t)); k != "" {
			decl[k] = struct{}{}
		}
	}
	keyCopy := make([]byte, len(signingKey))
	copy(keyCopy, signingKey)
	return &StreamingSigV4Verifier{
		signingKey:       keyCopy,
		amzDate:          amzDate,
		scope:            scope,
		prevSig:          strings.ToLower(strings.TrimSpace(seedSig)),
		requireTrailers:  requireTrailers,
		declaredTrailers: decl,
	}
}

// WireOptions attaches VerifyChunk and (when required) VerifyTrailers directly
// onto protocol.AWSChunkedOptions for O(1)-memory streaming verification.
func (s *StreamingSigV4Verifier) WireOptions(opts *protocol.AWSChunkedOptions) {
	if s == nil || opts == nil {
		return
	}
	opts.RequireChunkSignatures = true
	opts.OnChunk = s.VerifyChunk
	if s.requireTrailers {
		opts.OnTrailers = s.VerifyTrailers
	}
}

// VerifyChunk implements protocol.ChunkSignatureHook, validating the rolling
// HMAC-SHA256 signature for each chunk (including the terminating 0-byte chunk).
func (s *StreamingSigV4Verifier) VerifyChunk(_ int, chunkSHA256 [32]byte, chunkSignature string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	sigHex := strings.ToLower(strings.TrimSpace(chunkSignature))
	if len(sigHex) != 64 {
		return ErrSignatureDoesNotMatch
	}

	chunkSTS := "AWS4-HMAC-SHA256-PAYLOAD\n" +
		s.amzDate + "\n" +
		s.scope + "\n" +
		s.prevSig + "\n" +
		emptySHA256Hex + "\n" +
		hex.EncodeToString(chunkSHA256[:])

	expected := hex.EncodeToString(hmacSHA256(s.signingKey, []byte(chunkSTS)))
	if subtle.ConstantTimeCompare([]byte(expected), []byte(sigHex)) != 1 {
		return ErrSignatureDoesNotMatch
	}

	s.prevSig = expected
	s.chunkCount++
	return nil
}

// VerifyTrailers implements protocol.TrailerSignatureHook for
// STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER. Any undeclared trailer or invalid
// x-amz-trailer-signature fails immediately with ErrSignatureDoesNotMatch before
// the downstream storage upload is committed.
func (s *StreamingSigV4Verifier) VerifyTrailers(trailers http.Header, trailerSignature string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	sigHex := strings.ToLower(strings.TrimSpace(trailerSignature))
	if len(sigHex) != 64 {
		return ErrSignatureDoesNotMatch
	}

	// Collect all non-signature trailers and reject any undeclared trailer key.
	keys := make([]string, 0, len(trailers))
	valsByLower := make(map[string][]string, len(trailers))
	for k, vals := range trailers {
		lk := strings.ToLower(strings.TrimSpace(k))
		if lk == "" || lk == "x-amz-trailer-signature" {
			continue
		}
		if len(s.declaredTrailers) > 0 {
			if _, ok := s.declaredTrailers[lk]; !ok {
				return ErrSignatureDoesNotMatch
			}
		}
		if _, exists := valsByLower[lk]; !exists {
			keys = append(keys, lk)
		}
		valsByLower[lk] = append(valsByLower[lk], vals...)
	}
	sort.Strings(keys)

	var canon strings.Builder
	for _, k := range keys {
		cleaned := make([]string, len(valsByLower[k]))
		for i, v := range valsByLower[k] {
			cleaned[i] = collapseHeaderWhitespace(v)
		}
		canon.WriteString(k)
		canon.WriteByte(':')
		canon.WriteString(strings.Join(cleaned, ","))
		canon.WriteByte('\n')
	}

	trailerHash := sha256.Sum256([]byte(canon.String()))
	trailerSTS := "AWS4-HMAC-SHA256-TRAILER\n" +
		s.amzDate + "\n" +
		s.scope + "\n" +
		s.prevSig + "\n" +
		hex.EncodeToString(trailerHash[:])

	expected := hex.EncodeToString(hmacSHA256(s.signingKey, []byte(trailerSTS)))
	if subtle.ConstantTimeCompare([]byte(expected), []byte(sigHex)) != 1 {
		return ErrSignatureDoesNotMatch
	}
	s.prevSig = expected
	return nil
}

// ComputeChunkSignature computes a single AWS SigV4 streaming chunk signature
// (exported helper for client signing and golden streaming tests).
func ComputeChunkSignature(signingKey []byte, amzDate, scope, prevSig string, chunkData []byte) string {
	sum := sha256.Sum256(chunkData)
	sts := "AWS4-HMAC-SHA256-PAYLOAD\n" +
		amzDate + "\n" +
		scope + "\n" +
		strings.ToLower(prevSig) + "\n" +
		emptySHA256Hex + "\n" +
		hex.EncodeToString(sum[:])
	return hex.EncodeToString(hmacSHA256(signingKey, []byte(sts)))
}

// ComputeTrailerSignature computes an AWS SigV4 streaming trailer signature
// chained from prevSig (exported helper for client signing and golden tests).
func ComputeTrailerSignature(signingKey []byte, amzDate, scope, prevSig string, trailers http.Header) string {
	keys := make([]string, 0, len(trailers))
	valsByLower := make(map[string][]string, len(trailers))
	for k, vals := range trailers {
		lk := strings.ToLower(strings.TrimSpace(k))
		if lk == "" || lk == "x-amz-trailer-signature" {
			continue
		}
		if _, exists := valsByLower[lk]; !exists {
			keys = append(keys, lk)
		}
		valsByLower[lk] = append(valsByLower[lk], vals...)
	}
	sort.Strings(keys)

	var canon strings.Builder
	for _, k := range keys {
		cleaned := make([]string, len(valsByLower[k]))
		for i, v := range valsByLower[k] {
			cleaned[i] = collapseHeaderWhitespace(v)
		}
		canon.WriteString(k)
		canon.WriteByte(':')
		canon.WriteString(strings.Join(cleaned, ","))
		canon.WriteByte('\n')
	}
	sum := sha256.Sum256([]byte(canon.String()))
	sts := "AWS4-HMAC-SHA256-TRAILER\n" +
		amzDate + "\n" +
		scope + "\n" +
		strings.ToLower(prevSig) + "\n" +
		hex.EncodeToString(sum[:])
	return hex.EncodeToString(hmacSHA256(signingKey, []byte(sts)))
}

func hmacSHA256(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(data)
	return mac.Sum(nil)
}
