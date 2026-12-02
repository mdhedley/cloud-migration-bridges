package ddb

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
)

func TestLegacyAttributeUpdatesPutAddDeleteAndArchiveFlow(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, true)

	// Create table matching awsdocs/aws-doc-sdk-examples dynamodb_item_tracker.
	rr := doJSONOp(t, p, "CreateTable", map[string]any{
		"TableName": "doc-example-work-item-tracker",
		"KeySchema": []map[string]any{
			{"AttributeName": "iditem", "KeyType": "HASH"},
		},
		"AttributeDefinitions": []map[string]any{
			{"AttributeName": "iditem", "AttributeType": "S"},
		},
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("CreateTable status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Put initial work item.
	rr = doJSONOp(t, p, "PutItem", map[string]any{
		"TableName": "doc-example-work-item-tracker",
		"Item": map[string]any{
			"iditem":      map[string]any{"S": "item-1"},
			"description": map[string]any{"S": "Fix bridge"},
			"guide":       map[string]any{"S": "python"},
			"status":      map[string]any{"S": "open"},
			"name":        map[string]any{"S": "alice"},
			"archived":    map[string]any{"BOOL": false},
			"votes":       map[string]any{"N": "2"},
			"tags":        map[string]any{"SS": []string{"alpha", "beta"}},
			"temp":        map[string]any{"S": "remove-me"},
		},
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("PutItem status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Archive and exercise PUT (explicit + default omitted Action), ADD (N + SS), DELETE (set + whole attr).
	rr = doJSONOp(t, p, "UpdateItem", map[string]any{
		"TableName": "doc-example-work-item-tracker",
		"Key": map[string]any{
			"iditem": map[string]any{"S": "item-1"},
		},
		"AttributeUpdates": map[string]any{
			"archived": map[string]any{
				"Value":  map[string]any{"BOOL": true},
				"Action": "PUT",
			},
			"status": map[string]any{
				"Value": map[string]any{"S": "done"},
			},
			"votes": map[string]any{
				"Value":  map[string]any{"N": "3"},
				"Action": "ADD",
			},
			"tags": map[string]any{
				"Value":  map[string]any{"SS": []string{"alpha"}},
				"Action": "DELETE",
			},
			"temp": map[string]any{
				"Action": "DELETE",
			},
		},
		"ReturnValues": "ALL_NEW",
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("UpdateItem AttributeUpdates status=%d body=%s", rr.Code, rr.Body.String())
	}

	var updOut struct {
		Attributes map[string]map[string]any `json:"Attributes"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &updOut); err != nil {
		t.Fatalf("Unmarshal UpdateItem response: %v", err)
	}
	if got, ok := updOut.Attributes["archived"]["BOOL"].(bool); !ok || !got {
		t.Fatalf("archived=%v, want BOOL=true", updOut.Attributes["archived"])
	}
	if got, _ := updOut.Attributes["status"]["S"].(string); got != "done" {
		t.Fatalf("status=%v, want S=done", updOut.Attributes["status"])
	}
	if got, _ := updOut.Attributes["votes"]["N"].(string); got != "5" {
		t.Fatalf("votes=%v, want N=5", updOut.Attributes["votes"])
	}
	if _, exists := updOut.Attributes["temp"]; exists {
		t.Fatalf("expected temp attribute to be deleted, got %v", updOut.Attributes["temp"])
	}
	tagsRaw, ok := updOut.Attributes["tags"]["SS"].([]any)
	if !ok || len(tagsRaw) != 1 || tagsRaw[0] != "beta" {
		t.Fatalf("tags=%v, want SS=[beta]", updOut.Attributes["tags"])
	}

	// Verify Scan filter for archived=true finds item-1.
	rr = doJSONOp(t, p, "Scan", map[string]any{
		"TableName":        "doc-example-work-item-tracker",
		"FilterExpression": "archived = :v",
		"ExpressionAttributeValues": map[string]any{
			":v": map[string]any{"BOOL": true},
		},
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("Scan status=%d body=%s", rr.Code, rr.Body.String())
	}
	var scanOut struct {
		Count int `json:"Count"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &scanOut); err != nil {
		t.Fatalf("Unmarshal Scan response: %v", err)
	}
	if scanOut.Count != 1 {
		t.Fatalf("Scan Count=%d, want 1", scanOut.Count)
	}
}

func TestLegacyAttributeUpdatesWithConditionAndValidation(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, true)

	// Seed item in default Orders table.
	rr := doJSONOp(t, p, "PutItem", map[string]any{
		"TableName": "Orders",
		"Item": map[string]any{
			"PK":     map[string]any{"S": "ord-au"},
			"SK":     map[string]any{"S": "v1"},
			"status": map[string]any{"S": "pending"},
		},
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("PutItem status=%d body=%s", rr.Code, rr.Body.String())
	}

	// AttributeUpdates paired with ConditionExpression using user aliases.
	rr = doJSONOp(t, p, "UpdateItem", map[string]any{
		"TableName": "Orders",
		"Key": map[string]any{
			"PK": map[string]any{"S": "ord-au"},
			"SK": map[string]any{"S": "v1"},
		},
		"ConditionExpression": "#st = :expected",
		"ExpressionAttributeNames": map[string]string{
			"#st": "status",
		},
		"ExpressionAttributeValues": map[string]any{
			":expected": map[string]any{"S": "pending"},
		},
		"AttributeUpdates": map[string]any{
			"status": map[string]any{
				"Value":  map[string]any{"S": "shipped"},
				"Action": "PUT",
			},
			"counter": map[string]any{
				"Value":  map[string]any{"N": "1"},
				"Action": "ADD",
			},
		},
		"ReturnValues": "UPDATED_NEW",
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("conditional AttributeUpdates status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Error cases.
	cases := []struct {
		name string
		body map[string]any
	}{
		{
			name: "both_update_expression_and_attribute_updates",
			body: map[string]any{
				"TableName":        "Orders",
				"Key":              map[string]any{"PK": map[string]any{"S": "ord-au"}, "SK": map[string]any{"S": "v1"}},
				"UpdateExpression": "SET #s = :v",
				"AttributeUpdates": map[string]any{
					"status": map[string]any{"Value": map[string]any{"S": "x"}, "Action": "PUT"},
				},
			},
		},
		{
			name: "put_missing_value",
			body: map[string]any{
				"TableName": "Orders",
				"Key":       map[string]any{"PK": map[string]any{"S": "ord-au"}, "SK": map[string]any{"S": "v1"}},
				"AttributeUpdates": map[string]any{
					"status": map[string]any{"Action": "PUT"},
				},
			},
		},
		{
			name: "add_missing_value",
			body: map[string]any{
				"TableName": "Orders",
				"Key":       map[string]any{"PK": map[string]any{"S": "ord-au"}, "SK": map[string]any{"S": "v1"}},
				"AttributeUpdates": map[string]any{
					"counter": map[string]any{"Action": "ADD"},
				},
			},
		},
		{
			name: "invalid_action",
			body: map[string]any{
				"TableName": "Orders",
				"Key":       map[string]any{"PK": map[string]any{"S": "ord-au"}, "SK": map[string]any{"S": "v1"}},
				"AttributeUpdates": map[string]any{
					"status": map[string]any{"Value": map[string]any{"S": "x"}, "Action": "APPEND"},
				},
			},
		},
		{
			name: "unused_expression_attribute_values",
			body: map[string]any{
				"TableName": "Orders",
				"Key":       map[string]any{"PK": map[string]any{"S": "ord-au"}, "SK": map[string]any{"S": "v1"}},
				"ExpressionAttributeValues": map[string]any{
					":unused": map[string]any{"S": "x"},
				},
				"AttributeUpdates": map[string]any{
					"status": map[string]any{"Value": map[string]any{"S": "x"}, "Action": "PUT"},
				},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := doJSONOp(t, p, "UpdateItem", tc.body)
			if resp.Code != http.StatusBadRequest {
				t.Fatalf("case %s status=%d body=%s, want 400", tc.name, resp.Code, resp.Body.String())
			}
		})
	}
}
