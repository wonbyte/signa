package remittance

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

// ClaimID identifies one claim the remittance service settles. It is a UUID
// stored as 16 raw bytes. The claims service generates the same ids, so a
// ClaimID built from a ClaimEvent.ClaimID string refers to the same claim.
//
// The raw-array form is used on purpose, the same as payments.PaymentID. pgx v5
// encodes a [16]byte as a Postgres uuid value and scans a uuid back into a
// [16]byte, so no uuid library is needed. The type is a named array so it can
// be used as a map key and compared with ==.
type ClaimID [16]byte

// NewClaimID returns a new random UUID version 4 claim id.
//
// The 16 bytes come from crypto/rand, so ids cannot be guessed from earlier ids.
// Two fixed bit fields mark the value as a UUID version 4 under RFC 4122: the
// high nibble of byte 6 is set to 0100 (the version), and the top two bits of
// byte 8 are set to 10 (the RFC 4122 variant).
//
// It returns an error only if the operating system random source fails.
func NewClaimID() (ClaimID, error) {
	var id ClaimID

	// rand.Read fills the whole array or returns an error, so a short read
	// cannot leave zero bytes in the id.
	if _, err := rand.Read(id[:]); err != nil {
		return ClaimID{}, fmt.Errorf("remittance.NewClaimID: read random bytes: %w", err)
	}

	// Version 4: keep the low nibble of byte 6, replace the high nibble with 4.
	id[6] = (id[6] & 0x0f) | 0x40

	// RFC 4122 variant: keep the low six bits of byte 8, set the top two to 10.
	id[8] = (id[8] & 0x3f) | 0x80

	return id, nil
}

// String returns the id in the canonical 8-4-4-4-12 lowercase hex form, for
// example "3f2504e0-4f89-41d3-9a0c-0305e82c3301".
//
// The dashes are added by slicing a plain hex encoding. This avoids fmt for a
// value that is formatted on every log line and every event.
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
// stores any uuid and a claim created elsewhere must still parse.
//
// It returns an error for a wrong length, a misplaced dash or a non-hex
// character.
func ParseClaimID(s string) (ClaimID, error) {
	raw, err := parseUUID(s)
	if err != nil {
		return ClaimID{}, fmt.Errorf("remittance.ParseClaimID: %w", err)
	}
	return ClaimID(raw), nil
}

// parseUUID parses the 8-4-4-4-12 text form of a uuid into 16 bytes. It is
// shared by ParseClaimID and by the consumer, which reads event ids (Nats-Msg-Id)
// in the same text form. The checks run in the order the form needs them: length
// first, so the index math is safe, then the dash positions, then the hex.
func parseUUID(s string) ([16]byte, error) {
	var out [16]byte

	// The canonical form is always 36 bytes. Checking the length first makes the
	// index math below safe.
	if len(s) != 36 {
		return out, fmt.Errorf("want 36 characters, got %d", len(s))
	}

	// Dashes sit at fixed offsets. Anything else in those slots is a format error,
	// reported before the hex is decoded.
	for _, i := range []int{8, 13, 18, 23} {
		if s[i] != '-' {
			return out, fmt.Errorf("want '-' at position %d", i)
		}
	}

	// Remove the dashes so the remaining 32 characters are plain hex. hex.DecodeString
	// then rejects any non-hex character with an error.
	raw := s[0:8] + s[9:13] + s[14:18] + s[19:23] + s[24:36]
	b, err := hex.DecodeString(raw)
	if err != nil {
		return out, fmt.Errorf("decode hex: %w", err)
	}

	// After the length and dash checks, b has exactly 16 bytes, so the copy fills
	// the whole array.
	copy(out[:], b)
	return out, nil
}
