---------------------------- MODULE Payments ----------------------------
(***************************************************************************)
(* Payments service: patient copay.                                        *)
(*                                                                         *)
(* Rules checked here:                                                     *)
(*   S1  Idempotency     -- one key, one answer, no matter how many retries *)
(*   S2  Append-only     -- ledger rows are never changed or removed       *)
(*   S3  Money balance   -- every transaction nets to zero                 *)
(*   S3b Ledger is truth -- the amounts we report equal the ledger sums    *)
(*   S4  Payment order   -- captured <= authorized, refunded <= captured   *)
(*   S9  Expiry          -- an authorized hold past its time is expired    *)
(*   S9b No late capture -- captured_at <= expires_at, never both          *)
(*                                                                         *)
(* void is the client-side twin of expire: the saga calls it to release    *)
(* a hold now instead of waiting for the sweeper. It is always accepted    *)
(* and releases whatever is still on hold, which may be nothing, so a      *)
(* compensation can call it without knowing the exact state (S8 fence).    *)
(*                                                                         *)
(* Time: now is the Postgres clock. Every time check (Capture, Expire)     *)
(* reads it inside the transaction with the row locked (design fact 7),    *)
(* so clock skew between pods does not exist in this model.                *)
(*                                                                         *)
(* Failure model:                                                          *)
(*   - A request can be lost (Lose), re-sent (Resend), or delivered many   *)
(*     times (Deliver does not remove it from the wire).                   *)
(*   - A server crash inside the DB transaction rolls back. That is the    *)
(*     same as the request being lost, so Lose covers it.                  *)
(*   - A server crash after commit but before the reply is sent is the     *)
(*     same as the request being re-delivered later, so Deliver covers it. *)
(*                                                                         *)
(* Design facts this model depends on. The Go code must keep them:         *)
(*   - Ledger rows, amount updates, and the idempotency row are written    *)
(*     in ONE Postgres transaction.                                        *)
(*   - A rejected request is also stored under its key. A retry of a       *)
(*     rejected request gets the same rejection.                           *)
(*   - Money is integer minor units. No floats.                            *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS Keys,     \* idempotency keys the client may use
          MaxAmt,   \* largest amount in minor units; keep small for TLC
          TTL,      \* how long a hold lives after authorize
          MaxTime,  \* clock bound so the model is finite
          NONE      \* model value: "no request" / "no reply yet"
Ops == {"authorize", "capture", "refund", "void"}
Results == {"ok", "rejected"}
Accounts == {"patient", "hold", "pharmacy"}

VARIABLES
  req,        \* [Keys -> request | NONE]  what the client asked for under key k
  inflight,   \* SUBSET Keys               requests on the wire
  resp,       \* [Keys -> Results | NONE]  stored reply per key (idempotency table)
  seen,       \* [Keys -> SUBSET Results]  every reply the client ever received for k
  authorized, \* Int  amount authorized on the single payment in this model
  captured,   \* Int
  refunded,   \* Int
  released,   \* Int  hold money given back to the patient on expiry or void
  expired,    \* BOOLEAN  the sweeper has expired the hold
  now,        \* Nat  the Postgres clock
  expiresAt,  \* Nat  deadline set by authorize; 0 before authorize
  capturedAt, \* Nat  time of the first capture; 0 before any capture
  ledger      \* Seq of [txn: Keys \cup {"expire"}, acct: Accounts, amt: Int]

vars == <<req, inflight, resp, seen, authorized, captured, refunded,
          released, expired, now, expiresAt, capturedAt, ledger>>

\* Every variable except the one an action changes. Spelled out once so the
\* UNCHANGED lists below stay short and correct.
money == <<authorized, captured, refunded, released, expired, now, expiresAt, capturedAt, ledger>>

Request == [op: Ops, amt: 1..MaxAmt]
Row == [txn: Keys \cup {"expire"}, acct: Accounts, amt: Int]

TypeOK ==
  /\ req \in [Keys -> Request \cup {NONE}]
  /\ inflight \subseteq Keys
  /\ resp \in [Keys -> Results \cup {NONE}]
  /\ seen \in [Keys -> SUBSET Results]
  /\ authorized \in Nat /\ captured \in Nat /\ refunded \in Nat /\ released \in Nat
  /\ expired \in BOOLEAN
  /\ now \in 0..MaxTime /\ expiresAt \in Nat /\ capturedAt \in Nat
  /\ \A i \in 1..Len(ledger) : ledger[i] \in Row

Init ==
  /\ req = [k \in Keys |-> NONE]
  /\ inflight = {}
  /\ resp = [k \in Keys |-> NONE]
  /\ seen = [k \in Keys |-> {}]
  /\ authorized = 0 /\ captured = 0 /\ refunded = 0 /\ released = 0
  /\ expired = FALSE
  /\ now = 0 /\ expiresAt = 0 /\ capturedAt = 0
  /\ ledger = <<>>

-----------------------------------------------------------------------------
(* Helpers *)

RECURSIVE SumSeq(_)
SumSeq(s) == IF s = <<>> THEN 0 ELSE Head(s).amt + SumSeq(Tail(s))

\* Net of all rows for one transaction (one idempotency key).
TxnSum(k) == SumSeq(SelectSeq(ledger, LAMBDA r : r.txn = k))

\* Balance of one account.
Bal(a) == SumSeq(SelectSeq(ledger, LAMBDA r : r.acct = a))

\* Money still on hold.
Remaining == authorized - captured - released

\* Business guard. This is the S4 check done inside the DB transaction.
Allowed(op, amt) ==
  CASE op = "authorize" -> authorized = 0
    \* capture spends from what is still on hold, not from the original
    \* authorization. TLC found the difference: authorize, void, capture
    \* passed the old guard and overspent the hold (S4).
    [] op = "capture"   -> authorized > 0 /\ ~expired /\ now <= expiresAt
                           /\ amt <= Remaining
    [] op = "refund"    -> refunded + amt <= captured
    [] op = "void"      -> authorized > 0

\* Double-entry rows for one operation. Each pair sums to zero. void moves
\* whatever is left on hold; when nothing is left it writes no rows.
Rows(k, op, amt) ==
  CASE op = "authorize" -> << [txn |-> k, acct |-> "patient",  amt |-> -amt],
                              [txn |-> k, acct |-> "hold",     amt |->  amt] >>
    [] op = "capture"   -> << [txn |-> k, acct |-> "hold",     amt |-> -amt],
                              [txn |-> k, acct |-> "pharmacy", amt |->  amt] >>
    [] op = "refund"    -> << [txn |-> k, acct |-> "pharmacy", amt |-> -amt],
                              [txn |-> k, acct |-> "patient",  amt |->  amt] >>
    [] op = "void"      -> IF Remaining = 0 THEN <<>>
                           ELSE << [txn |-> k, acct |-> "hold",    amt |-> -Remaining],
                                   [txn |-> k, acct |-> "patient", amt |->  Remaining] >>

-----------------------------------------------------------------------------
(* Client and network *)

\* First send of a request under a fresh key.
Send(k, op, amt) ==
  /\ req[k] = NONE
  /\ req' = [req EXCEPT ![k] = [op |-> op, amt |-> amt]]
  /\ inflight' = inflight \cup {k}
  /\ UNCHANGED <<resp, seen, money>>

\* Client retry: same key, same body.
Resend(k) ==
  /\ req[k] # NONE
  /\ k \notin inflight
  /\ inflight' = inflight \cup {k}
  /\ UNCHANGED <<req, resp, seen, money>>

\* Network drops the request (or server crashed and rolled back).
Lose(k) ==
  /\ k \in inflight
  /\ inflight' = inflight \ {k}
  /\ UNCHANGED <<req, resp, seen, money>>

-----------------------------------------------------------------------------
(* Server *)

\* Server handles one delivery of k. k stays in inflight so the same
\* request can arrive again. That is how we model duplicates.
Deliver(k) ==
  /\ k \in inflight
  /\ LET r == req[k] IN
     IF resp[k] # NONE THEN
       \* Replay: return the stored reply, touch nothing else.
       /\ seen' = [seen EXCEPT ![k] = @ \cup {resp[k]}]
       /\ UNCHANGED <<req, inflight, resp, money>>
     ELSE IF Allowed(r.op, r.amt) THEN
       \* One DB transaction: ledger rows + amounts + idempotency row.
       /\ ledger' = ledger \o Rows(k, r.op, r.amt)
       /\ authorized' = IF r.op = "authorize" THEN authorized + r.amt ELSE authorized
       /\ captured'   = IF r.op = "capture"   THEN captured + r.amt   ELSE captured
       /\ refunded'   = IF r.op = "refund"    THEN refunded + r.amt   ELSE refunded
       /\ released'   = IF r.op = "void"      THEN released + Remaining ELSE released
       \* authorize sets the deadline from the DB clock; the first capture
       \* stamps captured_at from the same clock.
       /\ expiresAt'  = IF r.op = "authorize" THEN now + TTL ELSE expiresAt
       /\ capturedAt' = IF r.op = "capture" /\ capturedAt = 0 THEN now ELSE capturedAt
       /\ resp' = [resp EXCEPT ![k] = "ok"]
       /\ seen' = [seen EXCEPT ![k] = @ \cup {"ok"}]
       /\ UNCHANGED <<req, inflight, expired, now>>
     ELSE
       \* Rejected. Still stored so a retry gets the same answer.
       /\ resp' = [resp EXCEPT ![k] = "rejected"]
       /\ seen' = [seen EXCEPT ![k] = @ \cup {"rejected"}]
       /\ UNCHANGED <<req, inflight, money>>

-----------------------------------------------------------------------------
(* Clock and sweeper *)

Tick ==
  /\ now < MaxTime
  /\ now' = now + 1
  /\ UNCHANGED <<req, inflight, resp, seen, authorized, captured, refunded,
                 released, expired, expiresAt, capturedAt, ledger>>

\* The sweeper releases whatever is still on hold once the DB clock is past
\* the deadline, whether or not part of the hold was captured or refunded
\* first. It runs in one transaction, under the same row lock a capture
\* would take, so Capture and Expire can never both win (S9b). Only a hold
\* with nothing captured becomes "expired"; a partly captured payment keeps
\* its status and only its released amount grows. The review found the old
\* guard (captured = 0) left the rest of a partly captured hold locked for
\* ever; the Go sweeper had the same guard.
Expire ==
  /\ authorized > 0 /\ Remaining > 0
  /\ now > expiresAt
  /\ expired' = (captured = 0)
  /\ released' = released + Remaining
  /\ ledger' = ledger \o << [txn |-> "expire", acct |-> "hold",    amt |-> -Remaining],
                            [txn |-> "expire", acct |-> "patient", amt |->  Remaining] >>
  /\ UNCHANGED <<req, inflight, resp, seen, authorized, captured, refunded, now, expiresAt, capturedAt>>

Next ==
  \/ \E k \in Keys, op \in Ops, amt \in 1..MaxAmt : Send(k, op, amt)
  \/ \E k \in Keys : Resend(k) \/ Lose(k) \/ Deliver(k)
  \/ Tick \/ Expire

\* Fairness (assumed, not proven): the sweeper keeps running.
Spec == Init /\ [][Next]_vars /\ WF_vars(Expire)

-----------------------------------------------------------------------------
(* Rules *)

\* S1: for every key the client only ever sees one distinct reply.
S1_Idempotent == \A k \in Keys : Cardinality(seen[k]) <= 1

\* S2: the ledger only grows, and old rows never change.
S2_AppendOnly ==
  [][ /\ Len(ledger') >= Len(ledger)
      /\ \A i \in 1..Len(ledger) : ledger'[i] = ledger[i] ]_ledger

\* S3: each transaction nets to zero, including the sweeper's.
S3_Balanced == \A k \in Keys \cup {"expire"} : TxnSum(k) = 0

\* S3b: the reported amounts are exactly what the ledger says. This is the
\* projection the Go code keeps in the payments row.
S3b_LedgerIsTruth ==
  /\ Bal("hold")     = authorized - captured - released
  /\ Bal("pharmacy") = captured - refunded
  /\ Bal("patient")  = refunded + released - authorized

\* S4: money flows in order, and the hold is never over-spent.
S4_Order ==
  /\ captured <= authorized
  /\ refunded <= captured
  /\ captured + released <= authorized

\* S9: money still on hold past the deadline is eventually released. No
\* capture can land after the deadline (S9b), so only Expire or Void can
\* bring Remaining to zero. This covers a partly captured hold too.
S9_Expires ==
  (Remaining > 0 /\ now > expiresAt) ~> (Remaining = 0)

\* S9b: a capture never lands after the deadline, and an expired hold has
\* nothing captured. Never both.
S9b_NoLateCapture ==
  /\ captured > 0 => capturedAt <= expiresAt
  /\ expired => captured = 0

=============================================================================
