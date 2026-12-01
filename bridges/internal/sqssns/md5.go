package sqssns

import "github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/snscore"

// MessageAttribute mirrors AWS SQS/SNS MessageAttributeValue.
type MessageAttribute = snscore.MessageAttribute

// IsInternalAttribute returns true for internal bridge/GCP attributes excluded
// from user-visible MessageAttributes and MD5OfMessageAttributes.
func IsInternalAttribute(name string) bool {
	return snscore.IsInternalSQSAttribute(name)
}

// FilterUserAttributes returns a copy of attrs excluding all internal keys.
func FilterUserAttributes(attrs map[string]MessageAttribute) map[string]MessageAttribute {
	return snscore.FilterUserAttributes(attrs)
}

// ComputeBodyMD5 returns the lowercase hex MD5 digest of the UTF-8 body.
func ComputeBodyMD5(body string) string {
	return snscore.ComputeBodyMD5(body)
}

// ComputeMessageAttributesMD5 computes the canonical AWS MD5OfMessageAttributes
// excluding all internal attributes. Returns "" when no user attributes exist.
func ComputeMessageAttributesMD5(attrs map[string]MessageAttribute) string {
	return snscore.ComputeMessageAttributesMD5(attrs)
}

// EncodePubSubAttributes translates SQS/SNS MessageAttributes into BILINGUAL_NATIVE
// Pub/Sub string attributes (preserving "_t.<key>" type hints for non-String types).
func EncodePubSubAttributes(attrs map[string]MessageAttribute) map[string]string {
	return snscore.EncodePubSubAttributes(attrs)
}

// DecodePubSubAttributes reconstructs user-visible SQS MessageAttributes from
// BILINGUAL_NATIVE Pub/Sub attributes, stripping internal bridge/GCP keys.
func DecodePubSubAttributes(psAttrs map[string]string) map[string]MessageAttribute {
	return snscore.DecodePubSubAttributes(psAttrs)
}

// CloneMessageAttributes returns a defensive copy of attrs.
func CloneMessageAttributes(attrs map[string]MessageAttribute) map[string]MessageAttribute {
	return snscore.CloneMessageAttributes(attrs)
}
