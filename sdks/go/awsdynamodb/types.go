package awsdynamodb

import "github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"

// StoredDoc represents a document ID and raw Firestore field map returned by RangeScanBackend.
type StoredDoc struct {
	ID     string
	Fields map[string]any
}

// RangeScanResult holds the documents returned by RangeScanBackend.ScanRange and
// whether more documents exist beyond the requested maxReadDocs limit.
type RangeScanResult struct {
	Docs    []StoredDoc
	HasMore bool
}

// PutItemInput configures PutItemWithInput with optional aliases, ReturnValues, and TableSchema.
type PutItemInput struct {
	TableName                           string
	Item                                Item
	ConditionExpression                 string
	ExpressionAttributeNames            map[string]string
	ExpressionAttributeValues           map[string]AttributeValue
	ReturnValues                        string
	ReturnValuesOnConditionCheckFailure string
	TableSchema                         *ddbcore.TableSchema
}

// PutItemOutput holds optional Attributes returned by PutItemWithInput (when ReturnValues="ALL_OLD").
type PutItemOutput struct {
	Attributes Item
}

// DeleteItemInput configures DeleteItemWithInput with optional ConditionExpression, aliases, ReturnValues, and TableSchema.
type DeleteItemInput struct {
	TableName                           string
	Key                                 Item
	ConditionExpression                 string
	ExpressionAttributeNames            map[string]string
	ExpressionAttributeValues           map[string]AttributeValue
	ReturnValues                        string
	ReturnValuesOnConditionCheckFailure string
	TableSchema                         *ddbcore.TableSchema
}

// DeleteItemOutput holds optional Attributes returned by DeleteItemWithInput (when ReturnValues="ALL_OLD").
type DeleteItemOutput struct {
	Attributes Item
}

// UpdateItemInput configures Client.UpdateItem.
type UpdateItemInput struct {
	TableName                           string
	Key                                 Item
	UpdateExpression                    string
	ConditionExpression                 string
	ExpressionAttributeNames            map[string]string
	ExpressionAttributeValues           map[string]AttributeValue
	ReturnValues                        string
	ReturnValuesOnConditionCheckFailure string
	TableSchema                         *ddbcore.TableSchema
}

// UpdateItemOutput holds optional Attributes returned by Client.UpdateItem.
type UpdateItemOutput struct {
	Attributes Item
}

// QueryInput configures Client.Query and Client.QueryPage.
type QueryInput struct {
	TableName                 string
	IndexName                 string
	KeyConditionExpression    string
	FilterExpression          string
	ProjectionExpression      string
	ExpressionAttributeNames  map[string]string
	ExpressionAttributeValues map[string]AttributeValue
	ExclusiveStartKey         Item
	Limit                     *int
	ScanIndexForward          *bool
	Select                    string
	ConsistentRead            bool
	TableSchema               *ddbcore.TableSchema
}

// QueryOutput holds a single page of DynamoDB Query results.
type QueryOutput struct {
	Items            []Item
	Count            int
	ScannedCount     int
	LastEvaluatedKey Item
}

// ScanInput configures Client.Scan and Client.ScanPage.
type ScanInput struct {
	TableName                 string
	IndexName                 string
	FilterExpression          string
	ProjectionExpression      string
	ExpressionAttributeNames  map[string]string
	ExpressionAttributeValues map[string]AttributeValue
	ExclusiveStartKey         Item
	Limit                     *int
	Select                    string
	ConsistentRead            bool
	Segment                   int
	TotalSegments             int
	TableSchema               *ddbcore.TableSchema
}

// ScanOutput holds a single page of DynamoDB Scan results.
type ScanOutput struct {
	Items            []Item
	Count            int
	ScannedCount     int
	LastEvaluatedKey Item
}

// ExecuteStatementInput configures Client.ExecuteStatement.
type ExecuteStatementInput struct {
	Statement      string
	Parameters     []AttributeValue
	NextToken      string
	Limit          *int
	ConsistentRead bool
	TableName      string
	TableSchema    *ddbcore.TableSchema
}

// ExecuteStatementOutput holds PartiQL results and pagination token from Client.ExecuteStatement.
type ExecuteStatementOutput struct {
	Items     []Item
	NextToken string
}
