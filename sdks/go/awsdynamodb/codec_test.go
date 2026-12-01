package awsdynamodb_test

import (
	"errors"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb"
)

func TestEncodeELENRejectsNonDecimalSyntax(t *testing.T) {
	invalid := []string{
		"",
		"   ",
		"+",
		"-",
		".",
		"+.",
		"-.",
		"1/2",
		"-3/4",
		"1_000",
		"1_000.5",
		"0x10",
		"1,000",
		"1.2.3",
		"1e",
		"1e+",
		"1e-",
		"e5",
		".e5",
		"1e1.5",
		"1e99999",
		"NaN",
		"Inf",
		"-Inf",
		"Infinity",
		"1 2",
		"abc",
		"100000000000000000000000000000000000001", // 39 significant digits
	}
	for _, raw := range invalid {
		got, err := awsdynamodb.EncodeELEN(raw)
		if !errors.Is(err, awsdynamodb.ErrValidation) {
			t.Fatalf("EncodeELEN(%q) = (%q, %v), want ErrValidation", raw, got, err)
		}
	}
}

func TestEncodeELENValidDecimalsAndEdgeForms(t *testing.T) {
	cases := []struct {
		raw  string
		want string
	}{
		{"0", "1"},
		{"-0", "1"},
		{"-0.00e+10", "1"},
		{".5", "25005"},
		{"0.50", "25005"},
		{"5.", "25015"},
		{"+42", "250242"},
		{"1e3", "25041"},
		{"1.25e-2", "2499125"},
		{"-1.25e-2", "0500874~"},
		{"10000000000000000000000000000000000000", "25381"},
		{"10000000000000000000000000000000000001", "253810000000000000000000000000000000000001"},
	}
	for _, tc := range cases {
		got, err := awsdynamodb.EncodeELEN(tc.raw)
		if err != nil {
			t.Fatalf("EncodeELEN(%q) unexpected err: %v", tc.raw, err)
		}
		if got != tc.want {
			t.Fatalf("EncodeELEN(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}
}
