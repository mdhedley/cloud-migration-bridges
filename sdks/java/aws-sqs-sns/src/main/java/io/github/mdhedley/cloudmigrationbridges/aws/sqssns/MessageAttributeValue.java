package io.github.mdhedley.cloudmigrationbridges.aws.sqssns;

import java.util.Arrays;
import java.util.Objects;

/** Immutable representation of an SQS/SNS MessageAttributeValue. */
public record MessageAttributeValue(String dataType, String stringValue, byte[] binaryValue) {
    public MessageAttributeValue {
        Objects.requireNonNull(dataType, "dataType must not be null");
        if (binaryValue != null) {
            binaryValue = Arrays.copyOf(binaryValue, binaryValue.length);
        }
    }

    public static MessageAttributeValue ofString(String value) {
        return new MessageAttributeValue("String", value == null ? "" : value, null);
    }

    public static MessageAttributeValue ofNumber(String value) {
        return new MessageAttributeValue("Number", value == null ? "0" : value, null);
    }

    public static MessageAttributeValue ofBinary(byte[] value) {
        return new MessageAttributeValue("Binary", null, value == null ? new byte[0] : value);
    }

    @Override
    public byte[] binaryValue() {
        return binaryValue == null ? null : Arrays.copyOf(binaryValue, binaryValue.length);
    }
}
