--------------------------- MODULE Guard ---------------------------
EXTENDS Naturals, TLC
CONSTANT Broken, Mode
ASSUME Mode\in{"fixed","adaptive"}
VARIABLE state,held,unknown,closed,pending,dispatched,receipt,effects,automatic
vars==<<state,held,unknown,closed,pending,dispatched,receipt,effects,automatic>>
Init==/\ state="idle" /\ held=FALSE /\ unknown=FALSE /\ closed=FALSE
 /\ pending=TRUE /\ dispatched=0 /\ receipt=FALSE /\ effects=0 /\ automatic=0
Dispatch==/\ state="idle" /\ ~closed /\ pending /\ dispatched=0
 /\ state'="running" /\ held'=TRUE /\ pending'=FALSE /\ dispatched'=1
 /\ UNCHANGED <<unknown,closed,receipt,effects,automatic>>
\* Controller consumes uncertainty and publishes the public outcome atomically.
\* dispatched counts cohorts; already admitted backend calls are abstracted.
ReturnUnknown==/\ state="running" /\ state'="returned" /\ unknown'=TRUE
 /\ held'=(IF Broken="release" THEN FALSE ELSE TRUE)
 /\ closed'=(IF Broken="release" THEN FALSE ELSE TRUE)
 /\ UNCHANGED <<pending,dispatched,receipt,effects,automatic>>
QueueAnother==/\ state="running" /\ ~pending /\ pending'=TRUE
 /\ UNCHANGED <<state,held,unknown,closed,dispatched,receipt,effects,automatic>>
ServerCommit==/\ state\in{"running","returned"} /\ ~receipt
 /\ receipt'=TRUE /\ effects'=1
 /\ UNCHANGED <<state,held,unknown,closed,pending,dispatched,automatic>>
ServerAbort==/\ state="running" /\ ~receipt /\ state'="aborted" /\ held'=FALSE
 /\ UNCHANGED <<unknown,closed,pending,dispatched,receipt,effects,automatic>>
Observe==/\ state="returned"
 /\ UNCHANGED vars
DispatchPending==/\ state="returned" /\ pending
 /\ ((~closed /\ ~held) \/ Broken="dispatch")
 /\ state'="escaped" /\ dispatched'=2 /\ pending'=FALSE
 /\ UNCHANGED <<held,unknown,closed,receipt,effects,automatic>>
Next==DispatchPending\/Dispatch\/ReturnUnknown\/QueueAnother\/ServerCommit\/ServerAbort\/Observe
Spec==Init /\ [][Next]_vars
UncertaintyHeld==unknown=>(held /\ closed)
NoUnresolvedDispatch==unknown=>(dispatched<=1)
AtomicReceipt==effects=IF receipt THEN 1 ELSE 0
NoAutoReplay==automatic=0
=============================================================================
