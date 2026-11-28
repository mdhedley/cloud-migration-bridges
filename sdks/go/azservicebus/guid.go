package azservicebus

import (
	"fmt"

	"github.com/google/uuid"
)

// UUIDToDotNetGuidBytes encodes an RFC 4122 UUID in mixed-endian Microsoft .NET Guid wire order:
// Data1 (4B LE), Data2 (2B LE), Data3 (2B LE), Data4 (8B BE).
func UUIDToDotNetGuidBytes(u uuid.UUID) []byte {
	return []byte{
		u[3], u[2], u[1], u[0],
		u[5], u[4],
		u[7], u[6],
		u[8], u[9], u[10], u[11], u[12], u[13], u[14], u[15],
	}
}

// DotNetGuidBytesToUUID decodes 16 mixed-endian Microsoft .NET Guid bytes into an RFC 4122 UUID.
func DotNetGuidBytesToUUID(raw []byte) (uuid.UUID, error) {
	if len(raw) != 16 {
		return uuid.Nil, fmt.Errorf("expected 16 bytes for .NET Guid, got %d", len(raw))
	}
	rfc := [16]byte{
		raw[3], raw[2], raw[1], raw[0],
		raw[5], raw[4],
		raw[7], raw[6],
		raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
	}
	return uuid.UUID(rfc), nil
}
