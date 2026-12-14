---------------------------- MODULE Recovery ----------------------------
EXTENDS Naturals,FiniteSets,TLC
CONSTANT Broken,SamePayload
Ids==1..2
Payload(p)==IF SamePayload THEN 1 ELSE p
VARIABLE file,alive,requested,record,original,receipt,owners,live,gen,plan,effects,seen,automatic
vars==<<file,alive,requested,record,original,receipt,owners,live,gen,plan,effects,seen,automatic>>
Init==/\ file=[p\in Ids|->0] /\ alive=[p\in Ids|->TRUE] /\ requested=[p\in Ids|->FALSE]
 /\ record=0 /\ original=0 /\ receipt=FALSE /\ owners={} /\ live={} /\ gen=1 /\ plan=[p\in Ids|->1]
 /\ effects=0 /\ seen=[p\in Ids|->"none"] /\ automatic=0
Save(p)==/\ alive[p] /\ file[p]<2 /\ file'=[file EXCEPT ![p]=@+1]
 /\ UNCHANGED <<alive,requested,record,original,receipt,owners,live,gen,plan,effects,seen,automatic>>
Request(p)==/\ alive[p] /\ ~requested[p] /\ requested'=[requested EXCEPT ![p]=TRUE]
 /\ UNCHANGED <<file,alive,record,original,receipt,owners,live,gen,plan,effects,seen,automatic>>
Admit(p)==/\ alive[p] /\ requested[p] /\ (file[p]=2 \/ Broken="file") /\ record=0
 /\ record'=Payload(p) /\ original'=Payload(p)
 /\ UNCHANGED <<file,alive,requested,receipt,owners,live,gen,plan,effects,seen,automatic>>
Begin(p)==/\ alive[p] /\ requested[p] /\ (file[p]=2 \/ Broken="file") /\ record#0 /\ ~receipt
 /\ (Payload(p)=record \/ Broken="payload") /\ (plan[p]=gen \/ Broken="stale")
 /\ (owners={} \/ Broken="overlap") /\ p\notin owners
 /\ owners'=owners\union{p} /\ live'=live\union{p}
 /\ UNCHANGED <<file,alive,requested,record,original,receipt,gen,plan,effects,seen,automatic>>
Commit(p)==/\ p\in live /\ owners'=owners\{p} /\ live'=live\{p} /\ receipt'=TRUE /\ effects'=effects+1
 /\ requested'=[requested EXCEPT ![p]=FALSE]
 /\ UNCHANGED <<file,alive,record,original,gen,plan,seen,automatic>>
Abort(p)==/\ p\in live /\ owners'=owners\{p} /\ live'=live\{p}
 /\ requested'=[requested EXCEPT ![p]=FALSE]
 /\ UNCHANGED <<file,alive,record,original,receipt,gen,plan,effects,seen,automatic>>
Crash(p)==/\ alive[p] /\ alive'=[alive EXCEPT ![p]=FALSE] /\ requested'=[requested EXCEPT ![p]=FALSE]
 /\ owners'=(IF Broken="release" THEN owners\{p} ELSE owners)
 /\ UNCHANGED <<file,record,original,receipt,live,gen,plan,effects,seen,automatic>>
Restart(p)==/\ ~alive[p] /\ alive'=[alive EXCEPT ![p]=TRUE]
 /\ UNCHANGED <<file,requested,record,original,receipt,owners,live,gen,plan,effects,seen,automatic>>
Observe(p)==/\ alive[p] /\ owners={} /\ seen'=[seen EXCEPT ![p]=IF receipt THEN "committed" ELSE IF Broken="absent" THEN "aborted" ELSE "unknown"]
 /\ UNCHANGED <<file,alive,requested,record,original,receipt,owners,live,gen,plan,effects,automatic>>
Catalog==/\ gen=1 /\ owners={} /\ gen'=2
 /\ UNCHANGED <<file,alive,requested,record,original,receipt,owners,live,plan,effects,seen,automatic>>
Auto==/\ Broken="auto" /\ automatic=0 /\ \E p\in Ids:seen[p]="unknown"
 /\ automatic'=1 /\ UNCHANGED <<file,alive,requested,record,original,receipt,owners,live,gen,plan,effects,seen>>
Next==Catalog\/Auto\/\E p\in Ids:Save(p)\/Request(p)\/Admit(p)\/Begin(p)\/Commit(p)\/Abort(p)\/Crash(p)\/Restart(p)\/Observe(p)
Spec==Init /\ [][Next]_vars
SingleOwner==Cardinality(owners)<=1
CoveredNative==live\subseteq owners
NoStale==\A p\in owners:plan[p]=gen
PayloadBound==\A p\in owners:Payload(p)=record
PersistBeforeDispatch==\A p\in owners:file[p]=2
NoAutoReplay==automatic=0
NoFalseAbort==\A p\in Ids:seen[p]#"aborted"
AtomicReceipt==effects=IF receipt THEN 1 ELSE 0
=============================================================================
