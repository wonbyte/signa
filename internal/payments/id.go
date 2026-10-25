// Package payments implements the payment ledger and its invariants for the
// signa service. The rule IDs (S1, S2, ...) refer to spec/README.md.
package payments

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

// PaymentID identifies one payment. It is a UUID stored as 16 raw bytes.
//
// The raw-array form is used on purpose. pgx v5 encodes a [16]byte as a
// Postgres uuid value and scans a uuid back into a [16]byte, so no uuid
// library is needed. The type is a named array rather than a struct so it
// can be used as a map key and compared with ==.
type PaymentID [16]byte

// NewPaymentID returns a new random UUID version 4 payment id.
//
// The 16 bytes come from crypto/rand, not math/rand, so ids cannot be
// guessed from earlier ids. Two fixed bit fields mark the value as a UUID
// version 4 under RFC 4122: the high nibble of byte 6 is set to 0100 (the
// version), and the top two bits of byte 8 are set to 10 (the RFC 4122
// variant). Postgres accepts any uuid, but the rest of the code expects v4.
//
// It returns an error only if the operating system random source fails.
func NewPaymentID() (PaymentID, error) {
	var id PaymentID

	// rand.Read fills the whole array from the OS random source. It reads
	// the full length or returns an error, so a short read cannot leave
	// zero bytes in the id.
	if _, err := rand.Read(id[:]); err != nil {
		return PaymentID{}, fmt.Errorf("payments.NewPaymentID: read random bytes: %w", err)
	}

	// Version 4: keep the low nibble of byte 6, replace the high nibble with 4.
	id[6] = (id[6] & 0x0f) | 0x40

	// RFC 4122 variant: keep the low six bits of byte 8, set the top two to 10.
	id[8] = (id[8] & 0x3f) | 0x80

	return id, nil
}

// String returns the id in the canonical 8-4-4-4-12 lowercase hex form,
// for example "3f2504e0-4f89-41d3-9a0c-0305e82c3301".
//
// The dashes are inserted by slicing a plain hex encoding. This avoids
// fmt for a value that is formatted on every log line.
func (id PaymentID) String() string {
	// hex.EncodeToString yields 32 hex characters with no dashes.
	h := hex.EncodeToString(id[:])

	// Cut the 32 characters into the RFC 4122 groups of 8, 4, 4, 4 and 12.
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// ParsePaymentID parses the canonical 8-4-4-4-12 form produced by String.
//
// The input must be exactly 36 characters, with a dash at positions 8, 13,
// 18 and 23, and hex digits everywhere else. Upper and lower case hex are
// both accepted. The version and variant bits are not checked: Postgres
// stores any uuid, so a payment id created elsewhere must still parse.
//
// Errors are returned for a wrong length, a misplaced dash, or any
// non-hex character.
func ParsePaymentID(s string) (PaymentID, error) {
	// The canonical form is always 36 bytes. Checking the length first makes
	// the index math below safe.
	if len(s) != 36 {
		return PaymentID{}, fmt.Errorf("payments.ParsePaymentID: want 36 characters, got %d", len(s))
	}

	// Dashes sit at fixed offsets. Anything else in those slots is a format
	// error and is reported before the hex is decoded.
	for _, i := range []int{8, 13, 18, 23} {
		if s[i] != '-' {
			return PaymentID{}, fmt.Errorf("payments.ParsePaymentID: want '-' at position %d", i)
		}
	}

	// Remove the dashes so the remaining 32 characters are plain hex.
	// hex.DecodeString then rejects any non-hex character with an error.
	raw := s[0:8] + s[9:13] + s[14:18] + s[19:23] + s[24:36]
	b, err := hex.DecodeString(raw)
	if err != nil {
		return PaymentID{}, fmt.Errorf("payments.ParsePaymentID: decode hex: %w", err)
	}

	// After the length and dash checks, b has exactly 16 bytes, so the copy
	// fills the whole array.
	var id PaymentID
	copy(id[:], b)
	return id, nil
}
