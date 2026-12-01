package azservicebus

import (
	"github.com/google/uuid"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/sbcore"
)

// UUIDToDotNetGuidBytes encodes an RFC 4122 UUID in mixed-endian Microsoft .NET Guid wire order:
// Data1 (4B LE), Data2 (2B LE), Data3 (2B LE), Data4 (8B BE).
func UUIDToDotNetGuidBytes(u uuid.UUID) []byte {
	return sbcore.UUIDToDotNetGuidBytes(([16]byte)(u))
}

// DotNetGuidBytesToUUID decodes 16 mixed-endian Microsoft .NET Guid bytes into an RFC 4122 UUID.
func DotNetGuidBytesToUUID(raw []byte) (uuid.UUID, error) {
	u, err := sbcore.DotNetGuidBytesToUUID(raw)
	if err != nil {
		return uuid.Nil, err
	}
	return uuid.UUID(u), nil
}
