# signa formal spec

This directory holds the rules the system must obey, written in TLA+ and
checked by TLC.

**TLA+** is a language for writing the rules of a system as logic.
**TLC** is a program that tries every possible order of events in a small
model and checks that the rules hold in all of them. A Go test checks one
run. TLC checks every run of the model.

## Run

    make spec/check            # all specs
    make spec/check/Saga       # one spec, full output

Needs Java 11+. The TLC jar downloads to `bin/` on first use.

## Notation

| Symbol | Meaning |
|---|---|
| `[]P` | P is always true (an **invariant**) |
| `P ~> Q` | if P becomes true, then Q eventually becomes true (a **liveness** rule) |
| `/\` `\/` `=>` | and, or, implies |
| `\A x \in S` | for all x in S |
| `WF_vars(A)` | **weak fairness**: if action A stays possible, it eventually runs |

## Rules

Each rule has one ID. The ID appears in the spec, in the Go test that
covers it, and in the migration that enforces it. Grep the ID to find all
three.

| ID | Rule | Kind | Spec | Go test (planned) | DB constraint (planned) |
|---|---|---|---|---|---|
| S1 | Same idempotency key, same reply. Retries never run the work twice. | invariant | Payments | `internal/idempotency` | `UNIQUE (key)` on idempotency table |
| S2 | Ledger and remit rows are never updated or deleted. | action invariant | Payments, Remittance | `internal/payments/ledger_test.go` | `REVOKE UPDATE, DELETE` on ledger tables; trigger that raises |
| S3 | Every transaction nets to zero in the ledger. | invariant | Payments | `internal/payments/ledger_test.go` | `CHECK` via deferred constraint trigger |
| S3b | Reported amounts equal ledger sums. In code: `hold = authorized - captured - released`, `pharmacy = captured - refunded`, `patient = refunded + released - authorized`. | invariant | Payments | `internal/payments/service_test.go` | `CHECK (captured + released <= authorized)` |
| S4 | `captured <= authorized` and `refunded <= captured`. | invariant | Payments | `internal/payments/payment_test.go` | `CHECK (captured <= authorized AND refunded <= captured)` |
| S5 | An event reaches the broker only if its business change committed. | invariant | Outbox | `internal/outbox/outbox_test.go`, `internal/payments/events_test.go` | outbox row written in the same transaction |
| S6 | Every committed event is eventually applied by the consumer. | liveness | Outbox | `internal/outbox/publisher_test.go` | none; needs the publisher loop to run |
| S6b | A duplicate delivery never applies the effect twice. | invariant | Outbox | `internal/outbox/inbox_test.go` | `PRIMARY KEY (event_id, consumer)` on inbox table |
| S7 | A running saga ends in Done or Compensated. | liveness | Saga | `internal/checkout/saga_test.go` | none; needs the orchestrator loop to run |
| S8 | Compensated means every step is undone at its service. Done means every step is done. | invariant | Saga | `internal/checkout/saga_test.go` | step status enum; `CHECK` on saga terminal state |
| S9 | A pending hold past `expires_at` is eventually expired. | liveness | Payments | `internal/payments/sweeper_test.go` | none; needs the sweeper to run |
| S9b | A captured hold was captured before `expires_at`. | invariant | Payments | `internal/payments/payment_test.go` | `CHECK (captured_at IS NULL OR captured_at <= expires_at)` |
| C1 | A paid claim splits the cost exactly: `patient_pay + plan_paid = cost`, `patient_pay <= copay`. | invariant | Claims | `internal/claims/service_test.go` | `claims_split_chk` |
| C2 | A member who is not covered is never paid. | invariant | Claims | `internal/claims/service_test.go` | none; eligibility checked in the bill transaction |
| C3 | Reversed means it was paid; a reversed or rejected claim owes nothing. | invariant | Claims | `internal/claims/service_test.go` | `claims_unpaid_zero_chk`, `claims_reversed_chk` |
| C4 | One paid claim per fill. A duplicate B1 is rejected. | action invariant | Claims | `internal/claims/service_test.go` | partial `UNIQUE (member_id, ndc, service_date) WHERE status = 'paid'` |
| S10 | `0 <= settled <= billed` for every claim. | invariant | Remittance | `internal/remittance/remit_test.go` | `CHECK` via deferred constraint trigger |
| S10b | A reversed claim ends with settled = 0. | liveness | Remittance | `internal/remittance/adjust_test.go` | none; needs the adjust job to run |

## Failure model

What TLC tries in every spec where it applies:

- A message can be lost, re-sent, or delivered many times.
- A service can crash at any step. A crash inside a DB transaction is a
  rollback, which is the same as the step not happening. A crash after
  commit is the same as the reply being lost and the request arriving
  again.
- A step call can arrive at a service after the caller gave up on it.
- A step can fail at the service.

Clock skew is not modeled. Every time check uses the Postgres clock
inside the transaction that changes the row. See `Expiry.tla`.

## Design facts the code must keep

The proofs depend on these. Break one and the proof no longer applies.

1. Ledger rows, amount updates, and the idempotency row are written in
   one Postgres transaction. (S1, S2, S3, S3b)
2. A rejected request is also stored under its key. (S1)
3. The outbox row is written in the same transaction as the business
   change. Never after. (S5)
4. The consumer writes the inbox row in the same transaction as the
   effect. (S6b)
5. Compensate fences a step whose outcome is unknown. In code the fence
   is the idempotency key: the orchestrator re-sends the step with its
   deterministic key (`<checkout id>:<step>`) to pin the outcome, then
   undoes it. S1 at the service makes exactly one of the late original
   request and the pin do the work, so a late arrival can never run after
   the undo. (S8, `internal/checkout/saga.go`)
6. Every step and every compensate is idempotent under the saga id. (S7, S8)
7. `expires_at` checks use `now()` from Postgres with the row locked. (S9b)
8. Money is integer minor units. (S3, S10)
9. Events are at-least-once and unordered. Two publisher replicas use
   `SKIP LOCKED`, so events of one payment can arrive out of order. Every
   event carries the full state after the change, and consumers dedupe by
   `(event_id, consumer)` in the inbox. (S6, S6b)
10. A permanent gRPC error from a downstream call (InvalidArgument,
   FailedPrecondition, Unimplemented, ...) is a failed step, not an
   unknown outcome. Only transient codes are retried with the same key.
   Otherwise one bad request would retry forever and break S7.

## Fairness assumptions

Liveness rules (S6, S7, S9, S10b) assume background loops keep running:
the publisher, the consumer, the orchestrator, the sweeper, and the
adjust job. This is an assumption, not a proof. Kubernetes restarts
cover it in practice. Each loop gets a liveness probe.

## Mutation tests done

Each spec was broken on purpose once to confirm TLC catches it:

| Spec | Guard removed | TLC found |
|---|---|---|
| Payments | replay of stored reply | S1 violated |
| Outbox | send only from outbox | S5 violated |
| Saga | fence on compensate | NoLateExec violated |
| Claims | duplicate-bill guard | C4 violated |
| Payments | expiry guard in capture | S9b violated |
| Remittance | bound check in remit | S10 violated |

## Build loop

One task = one rule ID + one Go file. Each task prompt gives the
subagent: the spec file, the rule ID, the target file, and the project
rules. Merge gate: `go test -race ./...`, `staticcheck`, `govulncheck`,
`make spec/check`, all clean.
