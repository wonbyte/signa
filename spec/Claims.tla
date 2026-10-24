----------------------------- MODULE Claims -----------------------------
(***************************************************************************)
(* Claims service: NCPDP B1 (bill), B2 (reverse), E1 (eligibility).        *)
(*                                                                         *)
(* Words:                                                                  *)
(*   B1 bill         -- the pharmacy asks the plan to pay for a fill.      *)
(*                      The plan adjudicates: paid or rejected.            *)
(*   B2 reverse      -- the pharmacy cancels a paid claim.                 *)
(*   E1 eligibility  -- is this member covered right now? Read-only.       *)
(*   adjudication    -- the split of the cost: patient pays up to the      *)
(*                      copay, the plan pays the rest.                     *)
(*                                                                         *)
(* One claim is modeled. Several idempotency keys act on it so retries,    *)
(* duplicates and out-of-order delivery are covered, as in Payments.tla.   *)
(*                                                                         *)
(* Rules checked here:                                                     *)
(*   S1  Idempotency  -- same key, same reply                              *)
(*   C1  Split        -- paid => patient_pay + plan_paid = cost and         *)
(*                       patient_pay <= copay                              *)
(*   C2  Coverage     -- a member who is not covered is never paid         *)
(*   C3  Reversal     -- reversed => it was paid before, and a reversed or  *)
(*                       rejected claim owes nothing                       *)
(*   C4  One bill     -- a paid claim cannot be paid again (duplicate B1   *)
(*                       with a new key is rejected)                       *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS Keys,    \* idempotency keys
          MaxCost, \* largest ingredient cost; keep small
          Copay,   \* member copay in minor units
          NONE

Ops == {"bill", "reverse", "eligibility"}
Results == {"paid", "rejected", "reversed", "covered", "not_covered"}

VARIABLES
  covered,    \* BOOLEAN  member eligibility; fixed for the run
  req,        \* [Keys -> request | NONE]
  inflight,   \* SUBSET Keys
  resp,       \* [Keys -> Results | NONE]
  seen,       \* [Keys -> SUBSET Results]
  status,     \* "none" | "paid" | "rejected" | "reversed"
  cost,       \* Int  ingredient cost of the current claim
  patientPay, \* Int
  planPaid,   \* Int
  everPaid    \* BOOLEAN  the claim was paid at some point

vars == <<covered, req, inflight, resp, seen, status, cost, patientPay, planPaid, everPaid>>
claim == <<status, cost, patientPay, planPaid, everPaid>>

Request == [op: Ops, cost: 0..MaxCost]

TypeOK ==
  /\ covered \in BOOLEAN
  /\ req \in [Keys -> Request \cup {NONE}]
  /\ inflight \subseteq Keys
  /\ resp \in [Keys -> Results \cup {NONE}]
  /\ seen \in [Keys -> SUBSET Results]
  /\ status \in {"none", "paid", "rejected", "reversed"}
  /\ cost \in Nat /\ patientPay \in Nat /\ planPaid \in Nat
  /\ everPaid \in BOOLEAN

Init ==
  /\ covered \in BOOLEAN
  /\ req = [k \in Keys |-> NONE]
  /\ inflight = {}
  /\ resp = [k \in Keys |-> NONE]
  /\ seen = [k \in Keys |-> {}]
  /\ status = "none" /\ cost = 0 /\ patientPay = 0 /\ planPaid = 0
  /\ everPaid = FALSE

-----------------------------------------------------------------------------
(* Client and network, as in Payments.tla *)

Send(k, op, c) ==
  /\ req[k] = NONE
  /\ req' = [req EXCEPT ![k] = [op |-> op, cost |-> c]]
  /\ inflight' = inflight \cup {k}
  /\ UNCHANGED <<covered, resp, seen, claim>>

Resend(k) ==
  /\ req[k] # NONE /\ k \notin inflight
  /\ inflight' = inflight \cup {k}
  /\ UNCHANGED <<covered, req, resp, seen, claim>>

Lose(k) ==
  /\ k \in inflight
  /\ inflight' = inflight \ {k}
  /\ UNCHANGED <<covered, req, resp, seen, claim>>

-----------------------------------------------------------------------------
(* Server *)

Min(a, b) == IF a < b THEN a ELSE b

\* Adjudication. The patient pays up to the copay, the plan pays the rest.
\* Integer minor units; the split always sums to the cost (C1).
PatientShare(c) == Min(c, Copay)

\* Reply and new claim state for one operation, given the current state.
\* Returned as a record so Deliver can store the reply and apply the state
\* in one step, which is the one-transaction rule (design fact 1).
Outcome(op, c) ==
  CASE op = "eligibility" ->
         [reply |-> IF covered THEN "covered" ELSE "not_covered",
          st |-> status, cst |-> cost, pp |-> patientPay, pl |-> planPaid, ep |-> everPaid]
    [] op = "bill" ->
         IF status = "paid" THEN
           \* C4: a second B1 on a paid claim is a duplicate.
           [reply |-> "rejected", st |-> status, cst |-> cost, pp |-> patientPay, pl |-> planPaid, ep |-> everPaid]
         ELSE IF ~covered \/ c = 0 THEN
           [reply |-> "rejected", st |-> "rejected", cst |-> c, pp |-> 0, pl |-> 0, ep |-> everPaid]
         ELSE
           [reply |-> "paid", st |-> "paid", cst |-> c,
            pp |-> PatientShare(c), pl |-> c - PatientShare(c), ep |-> TRUE]
    [] op = "reverse" ->
         IF status = "paid" THEN
           [reply |-> "reversed", st |-> "reversed", cst |-> cost, pp |-> 0, pl |-> 0, ep |-> everPaid]
         ELSE
           [reply |-> "rejected", st |-> status, cst |-> cost, pp |-> patientPay, pl |-> planPaid, ep |-> everPaid]

Deliver(k) ==
  /\ k \in inflight
  /\ LET r == req[k] IN
     IF resp[k] # NONE THEN
       /\ seen' = [seen EXCEPT ![k] = @ \cup {resp[k]}]
       /\ UNCHANGED <<covered, req, inflight, resp, claim>>
     ELSE
       LET o == Outcome(r.op, r.cost) IN
       /\ resp' = [resp EXCEPT ![k] = o.reply]
       /\ seen' = [seen EXCEPT ![k] = @ \cup {o.reply}]
       /\ status' = o.st /\ cost' = o.cst
       /\ patientPay' = o.pp /\ planPaid' = o.pl /\ everPaid' = o.ep
       /\ UNCHANGED <<covered, req, inflight>>

Next ==
  \/ \E k \in Keys, op \in Ops, c \in 0..MaxCost : Send(k, op, c)
  \/ \E k \in Keys : Resend(k) \/ Lose(k) \/ Deliver(k)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Rules *)

S1_Idempotent == \A k \in Keys : Cardinality(seen[k]) <= 1

C1_Split ==
  status = "paid" => /\ patientPay + planPaid = cost
                     /\ patientPay <= Copay
                     /\ cost > 0

C2_Coverage == ~covered => (status # "paid" /\ ~everPaid)

C3_Reversal ==
  /\ status = "reversed" => everPaid
  /\ status \in {"reversed", "rejected", "none"} => patientPay = 0 /\ planPaid = 0

\* C4: the only way to be paid is through a bill, and a bill on a paid claim
\* changes nothing. Stated as an action rule: paid stays paid or becomes
\* reversed; it is never re-paid with different amounts.
C4_OneBill ==
  [][ status = "paid" => (status' = "paid" => (patientPay' = patientPay /\ planPaid' = planPaid /\ cost' = cost)) ]_claim

=============================================================================
