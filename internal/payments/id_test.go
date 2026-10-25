package payments

import (
	"strings"
	"testing"
)

// mustNewID returns a fresh payment id or fails the test. It keeps the test
// bodies short, because the id generator only fails when the OS random
// source is broken.
func mustNewID(t testing.TB) PaymentID {
	t.Helper()
	id, err := NewPaymentID()
	if err != nil {
		t.Fatalf("NewPaymentID: %v", err)
	}
	return id
}

// TestNewPaymentIDDistinct checks that NewPaymentID does not repeat values
// across many calls. A repeat would mean the generator is broken, or that
// two payments could share an id.
func TestNewPaymentIDDistinct(t *testing.T) {
	const n = 1000
	seen := make(map[PaymentID]bool, n)
	for i := 0; i < n; i++ {
		id := mustNewID(t)
		if seen[id] {
			t.Fatalf("duplicate id %s after %d draws", id, i)
		}
		seen[id] = true
	}
}

// TestNewPaymentIDVersionAndVariant checks the RFC 4122 bit fields of
// generated ids. It checks the raw bytes and also the hex string, so a
// mistake in String is caught as well.
func TestNewPaymentIDVersionAndVariant(t *testing.T) {
	for i := 0; i < 100; i++ {
		id := mustNewID(t)

		// Byte 6 holds the version in its high nibble. Version 4 is 0100.
		if v := id[6] >> 4; v != 4 {
			t.Fatalf("version nibble = %x, want 4 (id %s)", v, id)
		}
		// Byte 8 holds the variant in its top two bits. RFC 4122 is 10.
		if vr := id[8] >> 6; vr != 0b10 {
			t.Fatalf("variant bits = %b, want 10 (id %s)", vr, id)
		}

		// In the string form the version digit is the first char of the third
		// group (index 14), and the variant digit is the first char of the
		// fourth group (index 19), which must be one of 8, 9, a, b.
		s := id.String()
		if s[14] != '4' {
			t.Fatalf("string version digit = %c, want 4 (%s)", s[14], s)
		}
		if !strings.ContainsRune("89ab", rune(s[19])) {
			t.Fatalf("string variant digit = %c, want one of 89ab (%s)", s[19], s)
		}
	}
}

// TestPaymentIDStringParseRoundTrip checks that String and ParsePaymentID
// are inverses, and that a fixed known value parses to the expected bytes.
func TestPaymentIDStringParseRoundTrip(t *testing.T) {
	// A generated id must survive String then Parse unchanged.
	id := mustNewID(t)
	got, err := ParsePaymentID(id.String())
	if err != nil {
		t.Fatalf("ParsePaymentID(%q): %v", id.String(), err)
	}
	if got != id {
		t.Fatalf("round trip: got %s, want %s", got, id)
	}

	// A fixed literal pins the exact layout: the byte order and the dash
	// positions must match the RFC 4122 string form.
	const literal = "3f2504e0-4f89-41d3-9a0c-0305e82c3301"
	fixed, err := ParsePaymentID(literal)
	if err != nil {
		t.Fatalf("ParsePaymentID(literal): %v", err)
	}
	if fixed.String() != literal {
		t.Fatalf("String() = %q, want %q", fixed.String(), literal)
	}
	if fixed[0] != 0x3f || fixed[15] != 0x01 {
		t.Fatalf("first/last bytes = %x/%x, want 3f/01", fixed[0], fixed[15])
	}

	// Upper-case hex parses to the same id. String always writes lower case.
	upper, err := ParsePaymentID("3F2504E0-4F89-41D3-9A0C-0305E82C3301")
	if err != nil {
		t.Fatalf("ParsePaymentID(upper): %v", err)
	}
	if upper != fixed {
		t.Fatalf("upper-case parse = %s, want %s", upper, fixed)
	}
}

// TestParsePaymentIDRejects checks that malformed input returns an error.
// Each row breaks exactly one rule of the 8-4-4-4-12 form.
func TestParsePaymentIDRejects(t *testing.T) {
	const valid = "3f2504e0-4f89-41d3-9a0c-0305e82c3301"

	tests := []struct {
		name  string
		input string
	}{
		{name: "empty", input: ""},
		{name: "too short", input: valid[:35]},
		{name: "too long", input: valid + "0"},
		{name: "no dashes", input: strings.ReplaceAll(valid, "-", "") + "0000"},
		{name: "dash replaced at 8", input: valid[:8] + "_" + valid[9:]},
		{name: "dash shifted", input: valid[:13] + "0" + valid[14:]},
		{name: "non-hex letter", input: valid[:9] + "g" + valid[10:]},
		{name: "space inside", input: valid[:20] + " " + valid[21:]},
		{name: "braces", input: "{" + valid + "}"},
		{name: "urn prefix", input: "urn:uuid:" + valid},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParsePaymentID(tc.input); err == nil {
				t.Fatalf("ParsePaymentID(%q) returned no error", tc.input)
			}
		})
	}
}
