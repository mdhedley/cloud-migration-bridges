package kinesis

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

var (
	ErrInvalidIterator = errors.New("kinesis: invalid or tampered shard iterator")
	ErrExpiredIterator = errors.New("kinesis: shard iterator has expired")
)

const (
	IteratorTrimHorizon         = "TRIM_HORIZON"
	IteratorLatest              = "LATEST"
	IteratorAtSequenceNumber    = "AT_SEQUENCE_NUMBER"
	IteratorAfterSequenceNumber = "AFTER_SEQUENCE_NUMBER"
	IteratorAtTimestamp         = "AT_TIMESTAMP"
)

// IteratorToken is the HMAC-SHA256 sealed cursor passed across GetShardIterator -> GetRecords calls.
type IteratorToken struct {
	Version      int    `json:"v"`
	StreamName   string `json:"s"`
	ShardID      string `json:"sh"`
	ConsumerName string `json:"c"`
	Type         string `json:"t"`
	Seq          string `json:"seq,omitempty"`
	TimestampMs  int64  `json:"ts,omitempty"`
	AckBatch     string `json:"ack,omitempty"`
	ChainID      string `json:"cid,omitempty"`
	ExpiresUnix  int64  `json:"exp"`
}

// SealIterator signs tok using HMAC-SHA256.
func SealIterator(key []byte, tok IteratorToken) (string, error) {
	tok.Version = 1
	raw, err := json.Marshal(tok)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(raw)
	sig := mac.Sum(nil)
	return base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// UnsealIterator verifies signature and expiration of an encoded ShardIterator.
func UnsealIterator(key []byte, encoded string, now time.Time) (IteratorToken, error) {
	parts := strings.Split(encoded, ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return IteratorToken{}, ErrInvalidIterator
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return IteratorToken{}, ErrInvalidIterator
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return IteratorToken{}, ErrInvalidIterator
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(raw)
	expected := mac.Sum(nil)
	if !hmac.Equal(sig, expected) {
		return IteratorToken{}, ErrInvalidIterator
	}
	var tok IteratorToken
	if err := json.Unmarshal(raw, &tok); err != nil {
		return IteratorToken{}, ErrInvalidIterator
	}
	if tok.Version != 1 || tok.StreamName == "" || tok.ShardID == "" || tok.Type == "" {
		return IteratorToken{}, ErrInvalidIterator
	}
	if now.Unix() > tok.ExpiresUnix {
		return IteratorToken{}, ErrExpiredIterator
	}
	return tok, nil
}
