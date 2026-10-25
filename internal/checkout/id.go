// Package checkout implements the checkout saga for the signa service: one
// checkout bills a fill, authorizes and captures the patient copay, and undoes
// whatever is already done when a step is refused. The rule IDs (S7, S8, ...)
// refer to spec/README.md, and the actions named in comments (Invoke, Exec,
// Observe, Timeout, Compensate, Finish, Abort, Complete) refer to spec/Saga.tla.
package checkout

import (
	"fmt"

	"github.com/wonbyte/signa/internal/uuid"
)

// CheckoutID identifies one checkout. It is a UUID stored as 16 raw bytes.
// pgx v5 encodes a [16]byte as a Postgres uuid and scans one back, so no uuid
// library is needed; the shared code is in internal/uuid. The type is a named
// array so it can be a map key, compared with ==, and not mixed up with the
// id of another service.
//
// The checkout id is also the prefix of every downstream idempotency key
// ("<checkout id>:bill", "<checkout id>:void", ...). Because the id is random
// and unguessable, a key from one checkout can never collide with another.
type CheckoutID [16]byte

// NewCheckoutID returns a new random UUID version 4 id (see uuid.New for why the
// bytes come from crypto/rand). It returns an error only if the operating
// system random source fails.
func NewCheckoutID() (CheckoutID, error) {
	id, err := uuid.New()
	if err != nil {
		return CheckoutID{}, fmt.Errorf("checkout.NewCheckoutID: %w", err)
	}
	return CheckoutID(id), nil
}

// String returns the id in the canonical 8-4-4-4-12 lowercase hex form, for
// example "3f2504e0-4f89-41d3-9a0c-0305e82c3301".
func (id CheckoutID) String() string {
	return uuid.Format(id)
}

// ParseCheckoutID parses the canonical 8-4-4-4-12 form produced by String. Upper and
// lower case hex are accepted; the version bits are not checked, because
// Postgres stores any uuid. It returns an error for a wrong length, a
// misplaced dash, or a non-hex character.
func ParseCheckoutID(s string) (CheckoutID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return CheckoutID{}, fmt.Errorf("checkout.ParseCheckoutID: %w", err)
	}
	return CheckoutID(id), nil
}
