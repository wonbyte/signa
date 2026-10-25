// Package payments implements the payment ledger and its invariants for the
// signa service. The rule IDs (S1, S2, ...) refer to spec/README.md.
package payments

import (
	"fmt"

	"github.com/wonbyte/signa/internal/uuid"
)

// PaymentID identifies one payment. It is a UUID stored as 16 raw bytes. pgx
// v5 encodes a [16]byte as a Postgres uuid and scans one back, so no uuid
// library is needed; the shared code is in internal/uuid. The named type can
// be a map key, compares with ==, and is not mixed up with other services' ids.
type PaymentID [16]byte

// NewPaymentID returns a new random UUID version 4 payment id (see uuid.New
// for why the bytes come from crypto/rand). It returns an error only if the
// operating system random source fails.
func NewPaymentID() (PaymentID, error) {
	id, err := uuid.New()
	if err != nil {
		return PaymentID{}, fmt.Errorf("payments.NewPaymentID: %w", err)
	}
	return PaymentID(id), nil
}

// String returns the id in the canonical 8-4-4-4-12 lowercase hex form, for
// example "3f2504e0-4f89-41d3-9a0c-0305e82c3301".
func (id PaymentID) String() string {
	return uuid.Format(id)
}

// ParsePaymentID parses the canonical 8-4-4-4-12 form produced by String.
// Upper and lower case hex are accepted; the version bits are not checked,
// because Postgres stores any uuid. It returns an error for a wrong length, a
// misplaced dash, or a non-hex character.
func ParsePaymentID(s string) (PaymentID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return PaymentID{}, fmt.Errorf("payments.ParsePaymentID: %w", err)
	}
	return PaymentID(id), nil
}
