package cosmoscore

import (
	"fmt"
	"net/http"
	"testing"
)

func TestPatchAddAppendEnforcesMaxArrayLen(t *testing.T) {
	items := make([]any, maxPatchArrayLen)
	doc := map[string]any{
		"id":    "doc-1",
		"items": items,
	}
	req := PatchRequest{
		Operations: []PatchOperation{
			{Op: "add", Path: "/items/-", Value: "overflow"},
		},
	}
	_, qerr := ApplyPatch(doc, req)
	if qerr == nil {
		t.Fatal("expected BadRequest error when appending via /- to array at maxPatchArrayLen, got nil")
	}
	if qerr.HTTPStatus != http.StatusBadRequest {
		t.Fatalf("HTTPStatus = %d, want 400 (err=%v)", qerr.HTTPStatus, qerr)
	}
	if len(items) != maxPatchArrayLen {
		t.Fatalf("source slice length mutated: got %d, want %d", len(items), maxPatchArrayLen)
	}
}

func TestRegexMatchModifiersAndPrecompilation(t *testing.T) {
	docs := make([]map[string]any, 200)
	for i := range docs {
		if i%2 == 0 {
			docs[i] = map[string]any{
				"id":  fmt.Sprintf("d-%03d", i),
				"str": "line1\nPREFIX-val\nline3",
			}
		} else {
			docs[i] = map[string]any{
				"id":  fmt.Sprintf("d-%03d", i),
				"str": "other-content",
			}
		}
	}

	cases := []struct {
		name      string
		query     string
		wantCount int
	}{
		{
			name:      "regexmatch_case_insensitive",
			query:     "SELECT VALUE c.id FROM c WHERE REGEXMATCH(c.str, 'prefix-val', 'i')",
			wantCount: 100,
		},
		{
			name:      "regexmatch_multiline_and_case_insensitive",
			query:     "SELECT VALUE c.id FROM c WHERE REGEXMATCH(c.str, '^prefix-val$', 'mi')",
			wantCount: 100,
		},
		{
			name:      "regexmatch_dotall",
			query:     "SELECT VALUE c.id FROM c WHERE REGEXMATCH(c.str, 'line1.*line3', 's')",
			wantCount: 100,
		},
		{
			name:      "regexmatch_extended_whitespace_and_comments",
			query:     "SELECT VALUE c.id FROM c WHERE REGEXMATCH(c.str, 'PREFIX - val # match value\n', 'x')",
			wantCount: 100,
		},
		{
			name:      "regexmatch_extended_preserves_char_class_space",
			query:     "SELECT VALUE c.id FROM c WHERE REGEXMATCH('a b', 'a[ ]b # literal space in class', 'x')",
			wantCount: 200,
		},
		{
			name:      "regexmatch_invalid_modifier_returns_false",
			query:     "SELECT VALUE c.id FROM c WHERE REGEXMATCH(c.str, 'PREFIX', 'z')",
			wantCount: 0,
		},
		{
			name:      "like_multiline",
			query:     "SELECT VALUE c.id FROM c WHERE c.str LIKE 'line1%line3'",
			wantCount: 100,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q, qerr := ParseCosmosSQL(tc.query)
			if qerr != nil {
				t.Fatalf("ParseCosmosSQL(%q): %v", tc.query, qerr)
			}
			cache := newRegexEvalCache()
			cache.precompileQuery(q, nil)
			rows, _, _, _ := executeParsedCosmosSQLWithCache(q, docs, nil, 0, "", cache)
			if len(rows) != tc.wantCount {
				t.Fatalf("matched %d rows, want %d", len(rows), tc.wantCount)
			}
			if cache.compiles != 1 {
				t.Fatalf("regex compiled %d times across %d rows, want exactly 1", cache.compiles, len(docs))
			}
		})
	}
}
