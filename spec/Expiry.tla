----------------------------- MODULE Expiry -----------------------------
(***************************************************************************)
(* Time-limited state: an authorization hold that expires.                 *)
(*                                                                         *)
(* Words:                                                                  *)
(*   hold     -- money set aside by an authorize. It must be captured      *)
(*               before expires_at or it is released.                      *)
(*   sweeper  -- a loop that finds pending holds past expires_at and marks *)
(*               them expired.                                             *)
(*                                                                         *)
(* Design fact this model depends on. The Go code must keep it:            *)
(*   Every time check uses the DATABASE clock (Postgres now()) inside the  *)
(*   same transaction that changes the row, with the row locked. Capture   *)
(*   and Sweep can never both win. Application clocks are not used for     *)
(*   this decision, so clock skew between pods does not matter here.       *)
(*                                                                         *)
(* Rules checked here:                                                     *)
(*   S9  Expiry     -- a pending hold past its time is eventually expired  *)
(*   S9b No late capture -- a captured hold was captured in time           *)
(*                                                                         *)
(* Fairness (assumed): the sweeper keeps running.                          *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS Holds,    \* set of hold ids
          TTL,      \* time to live
          MaxTime   \* clock bound so the model is finite

VARIABLES
  now,        \* Nat  the DB clock
  state,      \* [Holds -> {"none","pending","captured","expired"}]
  expiresAt,  \* [Holds -> Nat]
  capturedAt  \* [Holds -> Nat]

vars == <<now, state, expiresAt, capturedAt>>

TypeOK ==
  /\ now \in 0..MaxTime
  /\ state \in [Holds -> {"none", "pending", "captured", "expired"}]
  /\ expiresAt \in [Holds -> Nat]
  /\ capturedAt \in [Holds -> Nat]

Init ==
  /\ now = 0
  /\ state = [h \in Holds |-> "none"]
  /\ expiresAt = [h \in Holds |-> 0]
  /\ capturedAt = [h \in Holds |-> 0]

-----------------------------------------------------------------------------

Tick ==
  /\ now < MaxTime
  /\ now' = now + 1
  /\ UNCHANGED <<state, expiresAt, capturedAt>>

\* Authorize creates a pending hold with a deadline.
Create(h) ==
  /\ state[h] = "none"
  /\ state' = [state EXCEPT ![h] = "pending"]
  /\ expiresAt' = [expiresAt EXCEPT ![h] = now + TTL]
  /\ UNCHANGED <<now, capturedAt>>

\* Capture. The time check is inside the DB transaction. A capture request
\* that arrives late finds the guard false and is rejected (no state change,
\* so it is just a disabled action here).
Capture(h) ==
  /\ state[h] = "pending"
  /\ now <= expiresAt[h]
  /\ state' = [state EXCEPT ![h] = "captured"]
  /\ capturedAt' = [capturedAt EXCEPT ![h] = now]
  /\ UNCHANGED <<now, expiresAt>>

\* Sweeper expires a pending hold past its deadline.
Sweep(h) ==
  /\ state[h] = "pending"
  /\ now > expiresAt[h]
  /\ state' = [state EXCEPT ![h] = "expired"]
  /\ UNCHANGED <<now, expiresAt, capturedAt>>

Next ==
  \/ Tick
  \/ \E h \in Holds : Create(h) \/ Capture(h) \/ Sweep(h)

Fairness == \A h \in Holds : WF_vars(Sweep(h))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* Rules *)

\* S9: pending and past the deadline leads to expired.
S9_Expires ==
  \A h \in Holds :
    (state[h] = "pending" /\ now > expiresAt[h]) ~> (state[h] = "expired")

\* S9b: a captured hold was captured in time. Never captured and expired.
S9b_NoLateCapture ==
  \A h \in Holds : state[h] = "captured" => capturedAt[h] <= expiresAt[h]

=============================================================================
