--------------------------- MODULE Remittance ---------------------------
(***************************************************************************)
(* Remittance: plan-side settlement.                                       *)
(*                                                                         *)
(* Words:                                                                  *)
(*   claim (B1)    -- the pharmacy bills the insurance plan.               *)
(*   reversal (B2) -- the pharmacy cancels a claim.                        *)
(*   remit         -- the plan pays. Payments come in pieces. Each piece   *)
(*                    is one append-only row.                              *)
(*   adjustment    -- a negative remit row that takes money back after a   *)
(*                    reversal.                                            *)
(*                                                                         *)
(* Rules checked here:                                                     *)
(*   S10  Settlement bound -- settled never exceeds billed, never below 0  *)
(*   S10b Reversal clears   -- a reversed claim ends with settled = 0      *)
(*   S2   Append-only       -- remit rows are never changed or removed     *)
(*                                                                         *)
(* Fairness (assumed): the adjustment job keeps running.                   *)
(***************************************************************************)
EXTENDS Integers, Sequences

CONSTANTS Claims, MaxAmt

VARIABLES
  claim,  \* [Claims -> {"none","billed","reversed"}]
  billed, \* [Claims -> Nat]  amount billed in minor units
  remit   \* Seq of [claim: Claims, amt: Int]  append-only settlement rows

vars == <<claim, billed, remit>>

Row == [claim: Claims, amt: Int]

TypeOK ==
  /\ claim \in [Claims -> {"none", "billed", "reversed"}]
  /\ billed \in [Claims -> Nat]
  /\ \A i \in 1..Len(remit) : remit[i] \in Row

Init ==
  /\ claim = [c \in Claims |-> "none"]
  /\ billed = [c \in Claims |-> 0]
  /\ remit = <<>>

-----------------------------------------------------------------------------

RECURSIVE SumSeq(_)
SumSeq(s) == IF s = <<>> THEN 0 ELSE Head(s).amt + SumSeq(Tail(s))

\* Total paid so far on one claim.
Settled(c) == SumSeq(SelectSeq(remit, LAMBDA r : r.claim = c))

\* B1: bill a claim.
Bill(c, amt) ==
  /\ claim[c] = "none"
  /\ claim' = [claim EXCEPT ![c] = "billed"]
  /\ billed' = [billed EXCEPT ![c] = amt]
  /\ UNCHANGED remit

\* B2: reverse a billed claim. Allowed even after money arrived.
Reverse(c) ==
  /\ claim[c] = "billed"
  /\ claim' = [claim EXCEPT ![c] = "reversed"]
  /\ UNCHANGED <<billed, remit>>

\* The plan pays a piece. Guard: never above what was billed.
\* The guard runs in the same DB transaction as the insert.
Remit(c, amt) ==
  /\ claim[c] = "billed"
  /\ Settled(c) + amt <= billed[c]
  /\ remit' = Append(remit, [claim |-> c, amt |-> amt])
  /\ UNCHANGED <<claim, billed>>

\* After a reversal, take back what was paid with one negative row.
Adjust(c) ==
  /\ claim[c] = "reversed"
  /\ Settled(c) > 0
  /\ remit' = Append(remit, [claim |-> c, amt |-> -Settled(c)])
  /\ UNCHANGED <<claim, billed>>

Next ==
  \/ \E c \in Claims, amt \in 1..MaxAmt : Bill(c, amt) \/ Remit(c, amt)
  \/ \E c \in Claims : Reverse(c) \/ Adjust(c)

Fairness == \A c \in Claims : WF_vars(Adjust(c))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* Rules *)

\* S10: settled stays inside [0, billed].
S10_Bound == \A c \in Claims : 0 <= Settled(c) /\ Settled(c) <= billed[c]

\* S10b: a reversed claim ends with nothing settled.
S10b_ReversalClears ==
  \A c \in Claims : (claim[c] = "reversed") ~> (Settled(c) = 0)

\* S2: remit rows only grow and old rows never change.
S2_AppendOnly ==
  [][ /\ Len(remit') >= Len(remit)
      /\ \A i \in 1..Len(remit) : remit'[i] = remit[i] ]_remit

=============================================================================
