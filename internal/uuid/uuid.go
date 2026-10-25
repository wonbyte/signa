// Package uuid creates, formats and parses RFC 4122 UUIDs as raw [16]byte
// values. It is the one copy of that code: each service keeps its own named
// id type (payments.PaymentID, claims.ClaimID, ...) for type safety, and those
// types call this package instead of carrying a private parser each.
//
// The raw-array form is used on purpose. pgx v5 encodes a [16]byte as a
// Postgres uuid value and scans a uuid back into a [16]byte, so no uuid
// library is needed (the project adds dependencies only with a clear reason).
package uuid

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

// New returns a random version 4 UUID.
//
// The bytes come from crypto/rand, not math/rand, so ids cannot be guessed
// from earlier ids. That matters: ids are prefixes of downstream idempotency
// keys, and a guessable id would let one caller collide with another's keys.
// The version nibble of byte 6 is set to 4 and the variant bits of byte 8 are
// set to 10, as RFC 4122 requires. It returns an error only if the operating
// system random source fails.
func New() ([16]byte, error) {
	var id [16]byte
	// rand.Read fills the whole array or returns an error, so a short read
	// cannot leave zero bytes in the id.
	if _, err := rand.Read(id[:]); err != nil {
		return [16]byte{}, fmt.Errorf("uuid.New: read random bytes: %w", err)
	}
	// Version 4: keep the low nibble of byte 6, replace the high nibble with 4.
	id[6] = (id[6] & 0x0f) | 0x40
	// RFC 4122 variant: keep the low six bits of byte 8, set the top two to 10.
	id[8] = (id[8] & 0x3f) | 0x80
	return id, nil
}

// Format returns id in the canonical 8-4-4-4-12 lowercase hex form, for
// example "3f2504e0-4f89-41d3-9a0c-0305e82c3301".
func Format(id [16]byte) string {
	// Encode to 32 plain hex characters, then cut the groups of 8, 4, 4, 4
	// and 12 by slicing. This avoids fmt for a value that is formatted on
	// every log line and every outbound request.
	h := hex.EncodeToString(id[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// Parse parses the canonical 8-4-4-4-12 form produced by Format.
//
// The input must be exactly 36 characters with a dash at positions 8, 13, 18
// and 23 and hex digits everywhere else. Upper and lower case hex are both
// accepted. The version and variant bits are not checked, because Postgres
// stores any uuid. It returns an error for a wrong length, a misplaced dash,
// or a non-hex character; the error does not carry a package prefix, so the
// caller's wrapper names the field.
func Parse(s string) ([16]byte, error) {
	var out [16]byte
	// The canonical form is always 36 bytes. Checking the length first makes
	// the index math below safe.
	if len(s) != 36 {
		return out, fmt.Errorf("want 36 characters, got %d", len(s))
	}
	// Dashes sit at fixed offsets. Anything else in those slots is reported
	// before the hex is decoded, so the error names the real problem.
	for _, i := range []int{8, 13, 18, 23} {
		if s[i] != '-' {
			return out, fmt.Errorf("want '-' at position %d", i)
		}
	}
	// Remove the dashes so the remaining 32 characters are plain hex. The
	// decoder rejects any other character with an error.
	raw := s[0:8] + s[9:13] + s[14:18] + s[19:23] + s[24:36]
	b, err := hex.DecodeString(raw)
	if err != nil {
		return out, fmt.Errorf("decode hex: %w", err)
	}
	// After the length and dash checks b has exactly 16 bytes, so the copy
	// fills the whole array.
	copy(out[:], b)
	return out, nil
}
