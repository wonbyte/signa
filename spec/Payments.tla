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

CONSTANTS Keys,   \* idempotency keys the client may use
          MaxAmt, \* largest amount in minor units; keep small for TLC
          NONE    \* model value: "no request" / "no reply yet"
Ops == {"authorize", "capture", "refund"}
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
  ledger      \* Seq of [txn: Keys, acct: Accounts, amt: Int]

vars == <<req, inflight, resp, seen, authorized, captured, refunded, ledger>>

Request == [op: Ops, amt: 1..MaxAmt]
Row == [txn: Keys, acct: Accounts, amt: Int]

TypeOK ==
  /\ req \in [Keys -> Request \cup {NONE}]
  /\ inflight \subseteq Keys
  /\ resp \in [Keys -> Results \cup {NONE}]
  /\ seen \in [Keys -> SUBSET Results]
  /\ authorized \in Nat /\ captured \in Nat /\ refunded \in Nat
  /\ \A i \in 1..Len(ledger) : ledger[i] \in Row

Init ==
  /\ req = [k \in Keys |-> NONE]
  /\ inflight = {}
  /\ resp = [k \in Keys |-> NONE]
  /\ seen = [k \in Keys |-> {}]
  /\ authorized = 0 /\ captured = 0 /\ refunded = 0
  /\ ledger = <<>>

-----------------------------------------------------------------------------
(* Helpers *)

RECURSIVE SumSeq(_)
SumSeq(s) == IF s = <<>> THEN 0 ELSE Head(s).amt + SumSeq(Tail(s))

\* Net of all rows for one transaction (one idempotency key).
TxnSum(k) == SumSeq(SelectSeq(ledger, LAMBDA r : r.txn = k))

\* Balance of one account.
Bal(a) == SumSeq(SelectSeq(ledger, LAMBDA r : r.acct = a))

\* Business guard. This is the S4 check done inside the DB transaction.
Allowed(op, amt) ==
  CASE op = "authorize" -> authorized = 0
    [] op = "capture"   -> authorized > 0 /\ captured + amt <= authorized
    [] op = "refund"    -> refunded + amt <= captured

\* Double-entry rows for one operation. Each pair sums to zero.
Rows(k, op, amt) ==
  CASE op = "authorize" -> << [txn |-> k, acct |-> "patient",  amt |-> -amt],
                              [txn |-> k, acct |-> "hold",     amt |->  amt] >>
    [] op = "capture"   -> << [txn |-> k, acct |-> "hold",     amt |-> -amt],
                              [txn |-> k, acct |-> "pharmacy", amt |->  amt] >>
    [] op = "refund"    -> << [txn |-> k, acct |-> "pharmacy", amt |-> -amt],
                              [txn |-> k, acct |-> "patient",  amt |->  amt] >>

-----------------------------------------------------------------------------
(* Client and network *)

\* First send of a request under a fresh key.
Send(k, op, amt) ==
  /\ req[k] = NONE
  /\ req' = [req EXCEPT ![k] = [op |-> op, amt |-> amt]]
  /\ inflight' = inflight \cup {k}
  /\ UNCHANGED <<resp, seen, authorized, captured, refunded, ledger>>

\* Client retry: same key, same body.
Resend(k) ==
  /\ req[k] # NONE
  /\ k \notin inflight
  /\ inflight' = inflight \cup {k}
  /\ UNCHANGED <<req, resp, seen, authorized, captured, refunded, ledger>>

\* Network drops the request (or server crashed and rolled back).
Lose(k) ==
  /\ k \in inflight
  /\ inflight' = inflight \ {k}
  /\ UNCHANGED <<req, resp, seen, authorized, captured, refunded, ledger>>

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
       /\ UNCHANGED <<req, inflight, resp, authorized, captured, refunded, ledger>>
     ELSE IF Allowed(r.op, r.amt) THEN
       \* One DB transaction: ledger rows + amounts + idempotency row.
       /\ ledger' = ledger \o Rows(k, r.op, r.amt)
       /\ authorized' = IF r.op = "authorize" THEN authorized + r.amt ELSE authorized
       /\ captured'   = IF r.op = "capture"   THEN captured + r.amt   ELSE captured
       /\ refunded'   = IF r.op = "refund"    THEN refunded + r.amt   ELSE refunded
       /\ resp' = [resp EXCEPT ![k] = "ok"]
       /\ seen' = [seen EXCEPT ![k] = @ \cup {"ok"}]
       /\ UNCHANGED <<req, inflight>>
     ELSE
       \* Rejected. Still stored so a retry gets the same answer.
       /\ resp' = [resp EXCEPT ![k] = "rejected"]
       /\ seen' = [seen EXCEPT ![k] = @ \cup {"rejected"}]
       /\ UNCHANGED <<req, inflight, authorized, captured, refunded, ledger>>

Next ==
  \/ \E k \in Keys, op \in Ops, amt \in 1..MaxAmt : Send(k, op, amt)
  \/ \E k \in Keys : Resend(k) \/ Lose(k) \/ Deliver(k)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Rules *)

\* S1: for every key the client only ever sees one distinct reply.
S1_Idempotent == \A k \in Keys : Cardinality(seen[k]) <= 1

\* S2: the ledger only grows, and old rows never change.
S2_AppendOnly ==
  [][ /\ Len(ledger') >= Len(ledger)
      /\ \A i \in 1..Len(ledger) : ledger'[i] = ledger[i] ]_ledger

\* S3: each transaction nets to zero.
S3_Balanced == \A k \in Keys : TxnSum(k) = 0

\* S3b: the reported amounts are exactly what the ledger says.
S3b_LedgerIsTruth ==
  /\ Bal("hold")     = authorized - captured
  /\ Bal("pharmacy") = captured - refunded
  /\ Bal("patient")  = refunded - authorized

\* S4: money flows in order.
S4_Order == captured <= authorized /\ refunded <= captured

=============================================================================
