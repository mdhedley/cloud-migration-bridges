package awssqssns

import "github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/snscore"

// MessageAttributeValue mirrors AWS SQS/SNS MessageAttributeValue.
type MessageAttributeValue = snscore.MessageAttribute

// IsInternalSQSAttribute reports whether name is internal bridge/PubSub metadata excluded from AWS MD5.
func IsInternalSQSAttribute(name string) bool {
	return snscore.IsInternalSQSAttribute(name)
}

// StripInternalAttributes returns a shallow copy without internal bridge/PubSub attributes.
func StripInternalAttributes[V any](attrs map[string]V) map[string]V {
	return snscore.StripInternalAttributes(attrs)
}

// MD5OfMessageBody returns lowercase hex MD5 of body.
func MD5OfMessageBody(body string) string {
	return snscore.ComputeBodyMD5(body)
}

// MD5OfMessageAttributes computes AWS SQS MD5OfMessageAttributes excluding internal keys.
// Returns "" when zero user attributes remain.
func MD5OfMessageAttributes(attrs map[string]MessageAttributeValue) string {
	return snscore.ComputeMessageAttributesMD5(attrs)
}
