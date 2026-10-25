package claims

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

// ClaimID identifies one claim. It is a UUID stored as 16 raw bytes, the same
// shape as payments.PaymentID.
//
// The raw-array form is used so pgx v5 can encode a [16]byte as a Postgres uuid
// and scan a uuid back into it, with no uuid library. The named array can be
// used as a map key and compared with ==.
type ClaimID [16]byte

// NewClaimID returns a new random UUID version 4 claim id.
//
// The 16 bytes come from crypto/rand, so ids cannot be guessed from earlier
// ids. The version nibble of byte 6 is set to 4 and the RFC 4122 variant bits
// of byte 8 are set to 10, so the value is a well-formed v4 UUID.
//
// It returns an error only if the operating system random source fails.
func NewClaimID() (ClaimID, error) {
	var id ClaimID

	// rand.Read fills the whole array or returns an error, so a short read
	// cannot leave zero bytes in the id.
	if _, err := rand.Read(id[:]); err != nil {
		return ClaimID{}, fmt.Errorf("claims.NewClaimID: read random bytes: %w", err)
	}

	// Version 4: keep the low nibble of byte 6, set the high nibble to 0100.
	id[6] = (id[6] & 0x0f) | 0x40

	// RFC 4122 variant: keep the low six bits of byte 8, set the top two to 10.
	id[8] = (id[8] & 0x3f) | 0x80

	return id, nil
}

// String returns the id in the canonical 8-4-4-4-12 lowercase hex form.
//
// The dashes are inserted by slicing a plain hex encoding. This avoids fmt for
// a value that is formatted on every log line and every event payload.
func (id ClaimID) String() string {
	// hex.EncodeToString yields 32 hex characters with no dashes.
	h := hex.EncodeToString(id[:])

	// Cut the 32 characters into the RFC 4122 groups of 8, 4, 4, 4 and 12.
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// ParseClaimID parses the canonical 8-4-4-4-12 form produced by String.
//
// The input must be exactly 36 characters, with a dash at positions 8, 13, 18
// and 23 and hex digits everywhere else. Upper and lower case hex are both
// accepted. The version and variant bits are not checked, because Postgres
// stores any uuid and a claim id created elsewhere must still parse.
//
// Errors are returned for a wrong length, a misplaced dash, or any non-hex
// character.
func ParseClaimID(s string) (ClaimID, error) {
	// The canonical form is always 36 bytes. Checking the length first makes the
	// index math below safe.
	if len(s) != 36 {
		return ClaimID{}, fmt.Errorf("claims.ParseClaimID: want 36 characters, got %d", len(s))
	}

	// Dashes sit at fixed offsets. Anything else in those slots is a format error
	// and is reported before the hex is decoded.
	for _, i := range []int{8, 13, 18, 23} {
		if s[i] != '-' {
			return ClaimID{}, fmt.Errorf("claims.ParseClaimID: want '-' at position %d", i)
		}
	}

	// Remove the dashes so the remaining 32 characters are plain hex.
	// hex.DecodeString rejects any non-hex character with an error.
	raw := s[0:8] + s[9:13] + s[14:18] + s[19:23] + s[24:36]
	b, err := hex.DecodeString(raw)
	if err != nil {
		return ClaimID{}, fmt.Errorf("claims.ParseClaimID: decode hex: %w", err)
	}

	// After the length and dash checks b has exactly 16 bytes, so the copy fills
	// the whole array.
	var id ClaimID
	copy(id[:], b)
	return id, nil
}
