----------------------------- MODULE Fairness -----------------------------
EXTENDS Naturals,Sequences,FiniteSets
CONSTANT Broken
VARIABLE queue,active,served
vars== <<queue,active,served>>
Init==/\ queue= <<1>> /\ active=0 /\ served=FALSE
Arrive==/\ 2\notin {queue[n]:n\in 1..Len(queue)} /\ active#2 /\ Len(queue)<2
 /\ queue'=Append(queue,2) /\ UNCHANGED <<active,served>>
Dispatch==/\ active=0 /\ Len(queue)>0
 /\ LET chosen==IF Broken THEN queue[Len(queue)] ELSE Head(queue) IN
  /\ active'=chosen /\ queue'=SelectSeq(queue,LAMBDA x:x#chosen)
 /\ UNCHANGED served
Return==/\ active#0 /\ served'=(served\/(active=1)) /\ active'=0 /\ UNCHANGED queue
Next==Arrive\/Dispatch\/Return
Spec==Init /\ [][Next]_vars /\ WF_vars(Dispatch) /\ WF_vars(Return)
EventuallyOld==<>served
=============================================================================
