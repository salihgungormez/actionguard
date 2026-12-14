----------------------------- MODULE Observe -----------------------------
EXTENDS Naturals,FiniteSets
CONSTANT Broken
Ids==1..2
VARIABLE receipt,live,started,effects,authority,phase,result,proof,replays
vars==<<receipt,live,started,effects,authority,phase,result,proof,replays>>
Init==/\ receipt=FALSE /\ live=FALSE /\ started=FALSE /\ effects=0 /\ authority=TRUE
 /\ phase=[i\in Ids|->"queued"] /\ result=[i\in Ids|->"none"] /\ proof=[i\in Ids|->FALSE] /\ replays=0
StartNative==/\ ~started /\ started'=TRUE /\ live'=TRUE /\ UNCHANGED <<receipt,effects,authority,phase,result,proof,replays>>
CommitNative==/\ live /\ receipt'=TRUE /\ effects'=effects+1 /\ live'=FALSE /\ UNCHANGED <<started,authority,phase,result,proof,replays>>
AbortNative==/\ live /\ live'=FALSE /\ UNCHANGED <<receipt,effects,started,authority,phase,result,proof,replays>>
ChangeAuthority==/\ authority /\ authority'=FALSE /\ UNCHANGED <<receipt,live,started,effects,phase,result,proof,replays>>
Begin(i)==/\ phase[i]="queued" /\ phase'=[phase EXCEPT ![i]="observing"] /\ UNCHANGED <<receipt,live,started,effects,authority,result,proof,replays>>
Match(i)==i=1
Complete(i)==/\ phase[i]="observing" /\ (~live \/ Broken="premature")
 /\ phase'=[phase EXCEPT ![i]="done"]
 /\ result'=[result EXCEPT ![i]=IF Broken="absent" /\ ~receipt THEN "aborted" ELSE IF Broken="premature" /\ live THEN "aborted" ELSE IF receipt /\ (authority \/ Broken="stale") /\ (Match(i) \/ Broken="payload") THEN "confirmed" ELSE "unknown"]
 /\ proof'=[proof EXCEPT ![i]=receipt /\ authority /\ Match(i) /\ ~live]
 /\ UNCHANGED <<receipt,live,started,effects,authority,replays>>
Unavailable(i)==/\ phase[i]="observing" /\ phase'=[phase EXCEPT ![i]="done"] /\ result'=[result EXCEPT ![i]="unknown"] /\ UNCHANGED <<receipt,live,started,effects,authority,proof,replays>>
Replay==/\ Broken="replay" /\ replays=0 /\ \E i\in Ids:result[i]="unknown"
 /\ replays'=1 /\ effects'=effects+1 /\ UNCHANGED <<receipt,live,started,authority,phase,result,proof>>
Next==StartNative\/CommitNative\/AbortNative\/ChangeAuthority\/Replay\/\E i\in Ids:Begin(i)\/Complete(i)\/Unavailable(i)
Spec==Init /\ [][Next]_vars
NoFalseProof==\A i\in Ids:result[i]="confirmed" => proof[i]
NoAbortFromAbsence==\A i\in Ids:result[i]#"aborted"
NoAutoReplay==replays=0
NativeAtomicity==effects=IF receipt THEN 1 ELSE 0
=============================================================================
