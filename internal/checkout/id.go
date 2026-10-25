// Package checkout implements the checkout saga for the signa service: one
// checkout bills a fill, authorizes and captures the patient copay, and undoes
// whatever is already done when a step is refused. The rule IDs (S7, S8, ...)
// refer to spec/README.md, and the actions named in comments (Invoke, Exec,
// Observe, Timeout, Compensate, Finish, Abort, Complete) refer to spec/Saga.tla.
package checkout

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

// CheckoutID identifies one checkout. It is a UUID stored as 16 raw bytes.
//
// The raw-array form is used on purpose, the same as payments.PaymentID. pgx
// v5 encodes a [16]byte as a Postgres uuid value and scans a uuid back into a
// [16]byte, so no uuid library is needed. The type is a named array so it can
// be a map key and compared with ==.
//
// The checkout id is also the prefix of every downstream idempotency key
// ("<checkout id>:bill", "<checkout id>:void", ...). Because the id is random
// and unguessable, a key from one checkout can never collide with another.
type CheckoutID [16]byte

// NewCheckoutID returns a new random UUID version 4 checkout id.
//
// The bytes come from crypto/rand, not math/rand, so ids cannot be guessed
// from earlier ids. The version nibble of byte 6 is set to 4 and the variant
// bits of byte 8 are set to 10, as RFC 4122 requires.
//
// It returns an error only if the operating system random source fails.
func NewCheckoutID() (CheckoutID, error) {
	var id CheckoutID

	// rand.Read fills the whole array or returns an error, so a short read
	// cannot leave zero bytes in the id.
	if _, err := rand.Read(id[:]); err != nil {
		return CheckoutID{}, fmt.Errorf("checkout.NewCheckoutID: read random bytes: %w", err)
	}

	// Version 4: keep the low nibble of byte 6, replace the high nibble with 4.
	id[6] = (id[6] & 0x0f) | 0x40

	// RFC 4122 variant: keep the low six bits of byte 8, set the top two to 10.
	id[8] = (id[8] & 0x3f) | 0x80

	return id, nil
}

// String returns the id in the canonical 8-4-4-4-12 lowercase hex form, for
// example "3f2504e0-4f89-41d3-9a0c-0305e82c3301". The string form is what is
// sent to the downstream services in idempotency keys and what is put in the
// outbox aggregate id.
func (id CheckoutID) String() string {
	// Encode to 32 plain hex characters, then cut the RFC 4122 groups of
	// 8, 4, 4, 4 and 12 by slicing. This avoids fmt for a value that is
	// formatted on every log line and every outbound request.
	h := hex.EncodeToString(id[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// ParseCheckoutID parses the canonical 8-4-4-4-12 form produced by String.
//
// The input must be exactly 36 characters with a dash at positions 8, 13, 18
// and 23, and hex digits everywhere else. Upper and lower case hex are both
// accepted. The version and variant bits are not checked, because Postgres
// stores any uuid.
//
// It returns an error for a wrong length, a misplaced dash, or a non-hex
// character. The HTTP layer uses it to turn a path segment into an id.
func ParseCheckoutID(s string) (CheckoutID, error) {
	// The canonical form is always 36 bytes. Checking the length first makes
	// the index math below safe.
	if len(s) != 36 {
		return CheckoutID{}, fmt.Errorf("checkout.ParseCheckoutID: want 36 characters, got %d", len(s))
	}

	// Dashes sit at fixed offsets. Anything else in those slots is reported
	// before the hex is decoded, so the error names the real problem.
	for _, i := range []int{8, 13, 18, 23} {
		if s[i] != '-' {
			return CheckoutID{}, fmt.Errorf("checkout.ParseCheckoutID: want '-' at position %d", i)
		}
	}

	// Remove the dashes so the remaining 32 characters are plain hex. The
	// decoder rejects any other character with an error.
	raw := s[0:8] + s[9:13] + s[14:18] + s[19:23] + s[24:36]
	b, err := hex.DecodeString(raw)
	if err != nil {
		return CheckoutID{}, fmt.Errorf("checkout.ParseCheckoutID: decode hex: %w", err)
	}

	// After the length and dash checks b has exactly 16 bytes, so the copy
	// fills the whole array.
	var id CheckoutID
	copy(id[:], b)
	return id, nil
}
