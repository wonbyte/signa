----------------------------- MODULE Outbox -----------------------------
(***************************************************************************)
(* Transactional outbox to NATS JetStream.                                 *)
(*                                                                         *)
(* Words:                                                                  *)
(*   outbox   -- a table in the SAME database as the business rows. An     *)
(*               event row is written in the same transaction as the       *)
(*               business change. So the event exists if and only if the   *)
(*               change exists.                                            *)
(*   publisher -- a loop that reads unpublished outbox rows, sends them to *)
(*               the broker, then marks them published.                    *)
(*   broker   -- NATS JetStream. Once it acks a message it keeps it.        *)
(*   consumer -- a service that reads from the broker and applies the      *)
(*               event. It keeps an inbox table of event ids it already    *)
(*               applied, written in the same transaction as the effect.   *)
(*                                                                         *)
(* Rules checked here:                                                     *)
(*   S5  Outbox safety  -- an event is sent only if its change committed   *)
(*   S6  Delivery       -- every committed event is eventually applied     *)
(*   S6b Applied once   -- duplicates from the broker do not apply twice   *)
(*                                                                         *)
(* Failure model:                                                          *)
(*   - The publisher can crash after Send and before Mark. Then it sends   *)
(*     again. So the broker can hold the same event more than once.        *)
(*   - The broker can deliver the same message to the consumer many times. *)
(*   - A crash inside any DB transaction rolls back, which is the same as  *)
(*     the action not happening.                                           *)
(*                                                                         *)
(* Fairness (assumed, not proven): the publisher and the consumer keep     *)
(* running. If they stop forever, S6 cannot hold.                          *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS Events

VARIABLES
  committed,  \* SUBSET Events  business changes committed in the DB
  outbox,     \* SUBSET Events  rows in the outbox table (published or not)
  published,  \* SUBSET Events  outbox rows marked published
  broker,     \* SUBSET Events  messages the broker has acked and stored
  applied,    \* SUBSET Events  consumer inbox: event ids whose effect ran
  applyCount  \* [Events -> Nat] how many times the effect ran (for S6b)

vars == <<committed, outbox, published, broker, applied, applyCount>>

TypeOK ==
  /\ committed \subseteq Events
  /\ outbox \subseteq Events
  /\ published \subseteq Events
  /\ broker \subseteq Events
  /\ applied \subseteq Events
  /\ applyCount \in [Events -> Nat]

Init ==
  /\ committed = {}
  /\ outbox = {}
  /\ published = {}
  /\ broker = {}
  /\ applied = {}
  /\ applyCount = [e \in Events |-> 0]

-----------------------------------------------------------------------------

\* Business write. The outbox row goes in the SAME transaction.
\* This is the one design fact that makes S5 true.
Commit(e) ==
  /\ e \notin committed
  /\ committed' = committed \cup {e}
  /\ outbox' = outbox \cup {e}
  /\ UNCHANGED <<published, broker, applied, applyCount>>

\* Publisher step 1: send an unpublished row to the broker.
\* Can run again for the same e (crash before Mark). That is a duplicate.
PublishSend(e) ==
  /\ e \in outbox \ published
  /\ broker' = broker \cup {e}
  /\ UNCHANGED <<committed, outbox, published, applied, applyCount>>

\* Publisher step 2: mark the row published, only after the broker acked.
PublishMark(e) ==
  /\ e \in outbox \ published
  /\ e \in broker
  /\ published' = published \cup {e}
  /\ UNCHANGED <<committed, outbox, broker, applied, applyCount>>

\* Consumer gets a delivery. The broker may deliver e many times.
\* Inbox check and effect are in ONE transaction, so the effect runs once.
Consume(e) ==
  /\ e \in broker
  /\ IF e \in applied THEN
       \* duplicate: ack and skip
       UNCHANGED <<applied, applyCount>>
     ELSE
       /\ applied' = applied \cup {e}
       /\ applyCount' = [applyCount EXCEPT ![e] = @ + 1]
  /\ UNCHANGED <<committed, outbox, published, broker>>

Next ==
  \E e \in Events : Commit(e) \/ PublishSend(e) \/ PublishMark(e) \/ Consume(e)

\* Weak fairness: if a step stays possible, it eventually runs.
Fairness ==
  \A e \in Events :
    /\ WF_vars(PublishSend(e))
    /\ WF_vars(PublishMark(e))
    /\ WF_vars(Consume(e))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* Rules *)

\* S5: nothing leaves the DB that was not committed. No phantom events.
S5_NoPhantom ==
  /\ outbox \subseteq committed
  /\ broker \subseteq committed
  /\ applied \subseteq committed

\* S6: every committed event is eventually applied by the consumer.
S6_Delivered == \A e \in Events : (e \in committed) ~> (e \in applied)

\* S6b: at-least-once delivery, exactly-once effect.
S6b_AppliedOnce == \A e \in Events : applyCount[e] <= 1

=============================================================================
