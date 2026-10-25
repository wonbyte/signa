package uuid

import (
	"strings"
	"testing"
)

// TestNewVersionAndVariant checks the RFC 4122 bits and that two ids differ.
func TestNewVersionAndVariant(t *testing.T) {
	a, err := New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	b, err := New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if a == b {
		t.Fatal("two New calls returned the same id")
	}
	if a[6]>>4 != 4 {
		t.Fatalf("version nibble = %x, want 4", a[6]>>4)
	}
	if a[8]>>6 != 2 {
		t.Fatalf("variant bits = %b, want 10", a[8]>>6)
	}
}

// TestFormatParseRoundTrip checks that Parse undoes Format.
func TestFormatParseRoundTrip(t *testing.T) {
	id, err := New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s := Format(id)
	if len(s) != 36 || s != strings.ToLower(s) {
		t.Fatalf("Format = %q, want 36 lowercase characters", s)
	}
	got, err := Parse(s)
	if err != nil {
		t.Fatalf("Parse(%q): %v", s, err)
	}
	if got != id {
		t.Fatalf("Parse(Format(id)) = %x, want %x", got, id)
	}
}

// TestParse is the table of accepted and refused inputs.
func TestParse(t *testing.T) {
	cases := []struct {
		name    string
		in      string
		wantErr string
	}{
		{"canonical", "3f2504e0-4f89-41d3-9a0c-0305e82c3301", ""},
		{"upper case", "3F2504E0-4F89-41D3-9A0C-0305E82C3301", ""},
		{"too short", "3f2504e0", "want 36 characters"},
		{"no dashes", "3f2504e04f8941d39a0c0305e82c3301xxxx", "want '-' at position 8"},
		{"misplaced dash", "3f2504e0-4f8941d3-9a0c-0305e82c3301-", "want '-' at position 13"},
		{"not hex", "zf2504e0-4f89-41d3-9a0c-0305e82c3301", "decode hex"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse(c.in)
			if c.wantErr == "" {
				if err != nil {
					t.Fatalf("Parse(%q) = %v, want nil", c.in, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Fatalf("Parse(%q) = %v, want an error containing %q", c.in, err, c.wantErr)
			}
		})
	}
}
