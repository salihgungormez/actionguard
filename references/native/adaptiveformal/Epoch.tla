------------------------------ MODULE Epoch ------------------------------
EXTENDS Naturals,FiniteSets,Sequences,TLC
CONSTANT Broken
Ids==1..4
Policies=={"serial_direct","pairwise","indexed"}
VARIABLE queue,active,invocations,quarantine,done,canceled,next,policy,epoch,owner,closed,unknown,finished,switches
vars== <<queue,active,invocations,quarantine,done,canceled,next,policy,epoch,owner,closed,unknown,finished,switches>>
Init==/\ queue= <<>> /\ active={} /\ invocations={} /\ quarantine={} /\ done={} /\ canceled={} /\ next=1
 /\ policy="serial_direct" /\ epoch=1 /\ owner=[i\in Ids|->0] /\ closed=FALSE /\ unknown=FALSE /\ finished=0 /\ switches= <<0>>
Accept==/\ next<=4 /\ ~closed /\ (Broken="capacity" \/ Len(queue)+Cardinality(active)+Cardinality(quarantine)<3)
 /\ queue'=Append(queue,next) /\ next'=next+1
 /\ UNCHANGED <<active,invocations,quarantine,done,canceled,policy,epoch,owner,closed,unknown,finished,switches>>
Dispatch==/\ Len(queue)>0 /\ ~closed
 /\ (Cardinality(active)<(IF policy="serial_direct" THEN 1 ELSE 2))
 /\ (Broken="cancel" \/ Head(queue)\notin canceled)
 /\ (\A i\in active:i%2#Head(queue)%2)
 /\ active'=active\union{Head(queue)} /\ invocations'=invocations\union{Head(queue)}
 /\ owner'=[owner EXCEPT ![Head(queue)]=epoch] /\ queue'=Tail(queue)
 /\ UNCHANGED <<quarantine,done,canceled,next,policy,epoch,closed,unknown,finished,switches>>
Return(i)==/\ i\in active /\ active'=active\{i} /\ invocations'=invocations\{i} /\ done'=done\union{i}
 /\ finished'=finished+1
 /\ UNCHANGED <<queue,quarantine,canceled,next,policy,epoch,owner,closed,unknown,switches>>
CancelQueued(i)==/\ i\in {queue[n]:n\in 1..Len(queue)} /\ i\notin canceled
 /\ canceled'=canceled\union{i}
 /\ queue'=(IF Broken="cancel" THEN queue ELSE SelectSeq(queue,LAMBDA x:x#i))
 /\ done'=done\union{i}
 /\ UNCHANGED <<active,invocations,quarantine,next,policy,epoch,owner,closed,unknown,finished,switches>>
CancelRunning(i)==/\ i\in active /\ i\notin canceled
 /\ canceled'=canceled\union{i}
 /\ active'=(IF Broken="release" THEN active\{i} ELSE active)
 /\ UNCHANGED <<queue,invocations,quarantine,done,next,policy,epoch,owner,closed,unknown,finished,switches>>
Unavailable(i)==/\ i\in active /\ active'=active\{i} /\ quarantine'=quarantine\union{i}
 /\ unknown'=TRUE /\ closed'=(Broken#"unknown")
 /\ UNCHANGED <<queue,invocations,done,canceled,next,policy,epoch,owner,finished,switches>>
Switch==/\ ~closed /\ (Broken="overlap" \/ (active={} /\ invocations={} /\ quarantine={}))
 /\ (Broken="oscillation" \/ finished-switches[Len(switches)]>=2)
 /\ \E p\in Policies\{policy}:policy'=p
 /\ epoch'=epoch+1 /\ epoch<5 /\ switches'=Append(switches,finished)
 /\ UNCHANGED <<queue,active,invocations,quarantine,done,canceled,next,owner,closed,unknown,finished>>
Next==Accept\/Dispatch\/Switch\/\E i\in Ids:Return(i)\/CancelQueued(i)\/CancelRunning(i)\/Unavailable(i)
Spec==Init /\ [][Next]_vars
SingleEpoch==\A i\in active:owner[i]=epoch
CoveredInvocation==invocations\subseteq active\union quarantine
UncertaintyBarrier==unknown=>closed
Capacity==Len(queue)+Cardinality(active)+Cardinality(quarantine)<=3
CanceledNotDispatched==\A i\in active:i\notin done
Dwell==\A n\in 2..Len(switches):switches[n]-switches[n-1]>=2
NoConflict==\A i,j\in active:i=j \/ i%2#j%2
=============================================================================
