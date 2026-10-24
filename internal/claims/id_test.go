package claims

import (
	"strings"
	"testing"
)

// TestNewClaimIDDistinctAndVersion checks that NewClaimID does not repeat values
// and that every id is a well-formed v4 UUID. A repeat would let two claims
// share an id, and a wrong version or variant would fail other UUID tools.
func TestNewClaimIDDistinctAndVersion(t *testing.T) {
	seen := make(map[ClaimID]bool, 500)
	for i := 0; i < 500; i++ {
		id, err := NewClaimID()
		if err != nil {
			t.Fatalf("NewClaimID: %v", err)
		}
		if seen[id] {
			t.Fatalf("duplicate id %s after %d draws", id, i)
		}
		seen[id] = true

		s := id.String()
		if s[14] != '4' {
			t.Fatalf("id %s: version nibble = %c, want 4", s, s[14])
		}
		if !strings.ContainsRune("89ab", rune(s[19])) {
			t.Fatalf("id %s: variant nibble = %c, want 8, 9, a or b", s, s[19])
		}
	}
}

// TestParseClaimIDRoundTrip checks that String and ParseClaimID are inverses,
// and that upper case hex is accepted.
func TestParseClaimIDRoundTrip(t *testing.T) {
	id, err := NewClaimID()
	if err != nil {
		t.Fatalf("NewClaimID: %v", err)
	}
	got, err := ParseClaimID(id.String())
	if err != nil {
		t.Fatalf("ParseClaimID(%s): %v", id, err)
	}
	if got != id {
		t.Fatalf("round trip = %s, want %s", got, id)
	}
	if _, err := ParseClaimID(strings.ToUpper(id.String())); err != nil {
		t.Fatalf("upper case form rejected: %v", err)
	}
}

// TestParseClaimIDRejects covers the three failure paths: wrong length, a dash
// in the wrong place, and a non-hex character.
func TestParseClaimIDRejects(t *testing.T) {
	const good = "3f2504e0-4f89-41d3-9a0c-0305e82c3301"
	tests := []struct {
		name string
		in   string
	}{
		{name: "empty", in: ""},
		{name: "too short", in: good[:35]},
		{name: "too long", in: good + "0"},
		{name: "dash moved", in: "3f2504e04-f89-41d3-9a0c-0305e82c3301"},
		{name: "non hex", in: "3f2504e0-4f89-41d3-9a0c-0305e82c330g"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseClaimID(tc.in); err == nil {
				t.Fatalf("ParseClaimID(%q) returned nil error", tc.in)
			}
		})
	}
}
