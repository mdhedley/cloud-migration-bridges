package ddb

import (
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
)

const (
	metaFieldName      = ddbcore.MetaFieldName
	strictRawFieldName = ddbcore.StrictRawFieldName
	strictVerFieldName = ddbcore.StrictVerFieldName
)

// DocIDForKey builds the deterministic, sort-preserving Document ID for key under schema.
func DocIDForKey(schema TableSchema, key Item) (string, error) {
	out, err := ddbcore.DocIDForKey(schema, key)
	return out, toDomainError(err)
}

// PrefixForPK returns the DocID prefix "<enc_pk>#~#" (or "<enc_pk>") for scanning a single PK.
func PrefixForPK(schema TableSchema, pkVal AttributeValue) (string, error) {
	out, err := ddbcore.PrefixForPK(schema, pkVal)
	return out, toDomainError(err)
}

func encodeKeyPart(keyType string, av AttributeValue, isSortKey bool) (string, error) {
	out, err := ddbcore.EncodeKeyPart(keyType, av, isSortKey)
	return out, toDomainError(err)
}

// ItemToDocumentFields translates a DynamoDB Item into native Document.Fields
// under BILINGUAL_NATIVE or STRICT_ENVELOPE.
func ItemToDocumentFields(item Item, mode codec.SchemaMode) (map[string]any, error) {
	out, err := ddbcore.ItemToDocumentFields(item, coretypes.SchemaMode(string(mode)))
	return out, toDomainError(err)
}

// DocumentFieldsToItem translates stored Document.Fields back to a DynamoDB Item.
func DocumentFieldsToItem(fields map[string]any, mode codec.SchemaMode) (Item, error) {
	out, err := ddbcore.DocumentFieldsToItem(fields, coretypes.SchemaMode(string(mode)))
	return out, toDomainError(err)
}

// PreserveNativeTimeFields restores untouched Stage 3 native time.Time fields
// in updated when their serialized RFC3339Nano string still matches existing.
func PreserveNativeTimeFields(existing, updated map[string]any) {
	ddbcore.PreserveNativeTimeFields(existing, updated)
}
