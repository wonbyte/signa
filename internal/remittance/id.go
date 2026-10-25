package remittance

import (
	"fmt"

	"github.com/wonbyte/signa/internal/uuid"
)

// ClaimID identifies one claim the remittance service settles. It is a UUID
// stored as 16 raw bytes, the same value as claims.ClaimID, so a ClaimID built
// from a ClaimEvent.ClaimID string refers to the same claim. Remittance never
// mints claim ids (the claims service does), so there is no constructor here;
// tests build ids with uuid.New. The shared code is in internal/uuid.
type ClaimID [16]byte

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
		return ClaimID{}, fmt.Errorf("remittance.ParseClaimID: %w", err)
	}
	return ClaimID(id), nil
}

// parseUUID parses the 8-4-4-4-12 text form of a uuid into 16 bytes. The
// consumer uses it for event ids (Nats-Msg-Id), which are uuids but not claim
// ids.
func parseUUID(s string) ([16]byte, error) {
	return uuid.Parse(s)
}
