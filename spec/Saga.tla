------------------------------ MODULE Saga ------------------------------
(***************************************************************************)
(* Checkout saga orchestrator.                                             *)
(*                                                                         *)
(* Words:                                                                  *)
(*   saga        -- a workflow of steps across services. If a step fails,  *)
(*                  the steps already done are undone in reverse order.    *)
(*   compensate  -- the undo of one step.                                  *)
(*   orchestrator -- the checkout service. It stores what it knows about   *)
(*                  each step in Postgres (rec). After a crash it reads    *)
(*                  rec back and continues.                                *)
(*   fence       -- when we compensate a step we also mark it "undone" at  *)
(*                  the service, even if it never ran. A late request for  *)
(*                  that step then finds the mark and does nothing.        *)
(*                                                                         *)
(* Two views of each step:                                                 *)
(*   svc[i]  the truth at the remote service                               *)
(*   rec[i]  what the orchestrator has written down                        *)
(* They differ when the orchestrator crashes after the call but before     *)
(* writing rec. The fix is: calls are idempotent, so Observe can ask again *)
(* and get the same answer.                                                *)
(*                                                                         *)
(* Rules checked here:                                                     *)
(*   S7  Saga finishes   -- a running saga ends in Done or Compensated     *)
(*   S8  Saga undo       -- Compensated means nothing is left done at any  *)
(*                          service. Done means every step is done.        *)
(*                                                                         *)
(* Failure model:                                                          *)
(*   - A step call may be slow. The request can reach the service AFTER    *)
(*     the orchestrator gave up and started to compensate.                 *)
(*   - The orchestrator can crash between the call and writing rec.        *)
(*   - A step can fail at the service.                                     *)
(*                                                                         *)
(* Fairness (assumed): the orchestrator and the services keep running.     *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS N  \* number of steps

Steps == 1..N

VARIABLES
  saga,  \* "Running" | "Done" | "Compensating" | "Compensated"
  sent,  \* SUBSET Steps     requests the orchestrator has put on the wire
  svc,   \* [Steps -> {"none","done","failed","undone"}]  truth at service
  rec    \* [Steps -> {"pending","done","failed","undone"}] orchestrator record

vars == <<saga, sent, svc, rec>>

TypeOK ==
  /\ saga \in {"Running", "Done", "Compensating", "Compensated"}
  /\ sent \subseteq Steps
  /\ svc \in [Steps -> {"none", "done", "failed", "undone"}]
  /\ rec \in [Steps -> {"pending", "done", "failed", "undone"}]

Init ==
  /\ saga = "Running"
  /\ sent = {}
  /\ svc = [i \in Steps |-> "none"]
  /\ rec = [i \in Steps |-> "pending"]

-----------------------------------------------------------------------------
(* Forward path *)

\* Orchestrator sends step i. Steps run in order.
Invoke(i) ==
  /\ saga = "Running"
  /\ i \notin sent
  /\ \A j \in 1..(i - 1) : rec[j] = "done"
  /\ sent' = sent \cup {i}
  /\ UNCHANGED <<saga, svc, rec>>

\* The service runs step i. Outcome is done or failed.
\* If the step was already fenced ("undone"), the request is a no-op.
\* The service stores the outcome under the saga's idempotency key.
Exec(i) ==
  /\ i \in sent
  /\ svc[i] = "none"
  /\ \E out \in {"done", "failed"} : svc' = [svc EXCEPT ![i] = out]
  /\ UNCHANGED <<saga, sent, rec>>

\* Orchestrator learns the outcome and writes it down.
\* A crash before this step just means Observe runs later. The idempotent
\* call returns the same stored outcome.
Observe(i) ==
  /\ saga = "Running"
  /\ rec[i] = "pending"
  /\ svc[i] \in {"done", "failed"}
  /\ rec' = [rec EXCEPT ![i] = svc[i]]
  /\ UNCHANGED <<saga, sent, svc>>

\* All steps done.
Complete ==
  /\ saga = "Running"
  /\ \A i \in Steps : rec[i] = "done"
  /\ saga' = "Done"
  /\ UNCHANGED <<sent, svc, rec>>

\* A step failed. Start undoing.
Abort ==
  /\ saga = "Running"
  /\ \E i \in Steps : rec[i] = "failed"
  /\ saga' = "Compensating"
  /\ UNCHANGED <<sent, svc, rec>>

\* A step is taking too long. Give up and undo. We do NOT know whether the
\* service ran it. The fence in Compensate handles both cases.
Timeout ==
  /\ saga = "Running"
  /\ \E i \in sent : rec[i] = "pending"
  /\ saga' = "Compensating"
  /\ UNCHANGED <<sent, svc, rec>>

-----------------------------------------------------------------------------
(* Backward path *)

\* Undo step i, highest index first. Works for every state of i:
\*   done    -> real undo
\*   failed  -> nothing to undo, write the fence
\*   pending -> we do not know; write the fence so a late Exec is a no-op
\* The service writes "undone" and the orchestrator writes rec in its own
\* transaction. If the orchestrator crashes in between, it just runs
\* Compensate(i) again. The service call is idempotent.
Compensate(i) ==
  /\ saga = "Compensating"
  /\ rec[i] # "undone"
  /\ \A j \in (i + 1)..N : rec[j] = "undone"
  /\ svc' = [svc EXCEPT ![i] = "undone"]
  /\ rec' = [rec EXCEPT ![i] = "undone"]
  /\ UNCHANGED <<saga, sent>>

Finish ==
  /\ saga = "Compensating"
  /\ \A i \in Steps : rec[i] = "undone"
  /\ saga' = "Compensated"
  /\ UNCHANGED <<sent, svc, rec>>

Next ==
  \/ \E i \in Steps : Invoke(i) \/ Exec(i) \/ Observe(i) \/ Compensate(i)
  \/ Complete \/ Abort \/ Timeout \/ Finish

Fairness ==
  /\ \A i \in Steps :
       /\ WF_vars(Invoke(i))
       /\ WF_vars(Exec(i))
       /\ WF_vars(Observe(i))
       /\ WF_vars(Compensate(i))
  /\ WF_vars(Complete)
  /\ WF_vars(Abort)
  /\ WF_vars(Finish)
  \* No fairness on Timeout. It is allowed, not required.

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* Rules *)

\* S7: a running saga always ends.
S7_Terminates == (saga = "Running") ~> (saga \in {"Done", "Compensated"})

\* S8: the end state matches the truth at every service.
\* "Compensated" with a step still "done" at a service is lost money.
S8_Consistent ==
  /\ saga = "Compensated" => \A i \in Steps : svc[i] = "undone"
  /\ saga = "Done"        => \A i \in Steps : svc[i] = "done"

\* A late request can never run a step after it was fenced.
NoLateExec == \A i \in Steps : rec[i] = "undone" => svc[i] = "undone"

=============================================================================
