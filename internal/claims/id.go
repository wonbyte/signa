package claims

import (
	"fmt"

	"github.com/wonbyte/signa/internal/uuid"
)

// ClaimID identifies one claim. It is a UUID stored as 16 raw bytes, the same
// as payments.PaymentID: pgx v5 encodes a [16]byte as a Postgres uuid, and the
// shared code is in internal/uuid. The named type keeps it apart from the ids
// of other services.
type ClaimID [16]byte

// NewClaimID returns a new random UUID version 4 id (see uuid.New for why the
// bytes come from crypto/rand). It returns an error only if the operating
// system random source fails.
func NewClaimID() (ClaimID, error) {
	id, err := uuid.New()
	if err != nil {
		return ClaimID{}, fmt.Errorf("claims.NewClaimID: %w", err)
	}
	return ClaimID(id), nil
}

// String returns the id in the canonical 8-4-4-4-12 lowercase hex form, for
// example "3f2504e0-4f89-41d3-9a0c-0305e82c3301".
func (id ClaimID) String() string {
	return uuid.Format(id)
}

// ParseClaimID parses the canonical 8-4-4-4-12 form produced by String. Upper and
// lower case hex are accepted; the version bits are not checked, because
// Postgres stores any uuid. It returns an error for a wrong length, a
// misplaced dash, or a non-hex character.
func ParseClaimID(s string) (ClaimID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return ClaimID{}, fmt.Errorf("claims.ParseClaimID: %w", err)
	}
	return ClaimID(id), nil
}
