----------------------------- MODULE Lifecycle -----------------------------
EXTENDS Naturals,FiniteSets
CONSTANT Broken
Jobs==1..2
VARIABLE active,queue,done,closed,exited
vars==<<active,queue,done,closed,exited>>
Init==/\ active=0 /\ queue=Jobs /\ done={} /\ closed=FALSE /\ exited=FALSE
Claim==/\ ~closed /\ active=0 /\ queue#{} /\ \E i\in queue: /\ active'=i /\ queue'=queue\{i} /\ UNCHANGED <<done,closed,exited>>
Finish==/\ active#0 /\ done'=done\union{active} /\ active'=0 /\ UNCHANGED <<queue,closed,exited>>
Close==/\ ~closed /\ closed'=TRUE /\ UNCHANGED <<active,queue,done,exited>>
Drain==/\ closed /\ active=0 /\ queue#{} /\ done'=done\union queue /\ queue'={} /\ UNCHANGED <<active,closed,exited>>
Exit==/\ closed /\ active=0 /\ queue={} /\ ~exited /\ exited'=TRUE /\ UNCHANGED <<active,queue,done,closed>>
Crash==/\ active#0 /\ ~exited /\ closed'=TRUE /\ exited'=TRUE
 /\ done'=(IF Broken THEN done ELSE Jobs) /\ active'=(IF Broken THEN active ELSE 0) /\ queue'=(IF Broken THEN queue ELSE {})
Next==Claim\/Finish\/Close\/Drain\/Exit\/Crash
Spec==Init /\ [][Next]_vars /\ WF_vars(Finish) /\ WF_vars(Close) /\ WF_vars(Drain) /\ WF_vars(Exit)
NoLostHandles==exited => done=Jobs /\ active=0 /\ queue={}
Bounded==Cardinality(queue)<=2 /\ active\in 0..2
EventuallyStopped==<>exited
=============================================================================
