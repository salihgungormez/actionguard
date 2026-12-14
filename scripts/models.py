import hashlib,json,subprocess,sys,tempfile
from pathlib import Path
R=Path(__file__).resolve().parents[1];jar=Path(sys.argv[1]);out=Path(sys.argv[2]);out.mkdir(parents=True,exist_ok=False)
assert hashlib.sha256(jar.read_bytes()).hexdigest()==(R/'tools/TLA-SHA256').read_text().strip(),'unreviewed TLA tool binary'
core={'guard-release':'UncertaintyHeld','guard-dispatch':'NoUnresolvedDispatch','file':'PersistBeforeDispatch','overlap':'SingleOwner','release':'CoveredNative','stale':'NoStale','payload':'PayloadBound','absent':'NoFalseAbort','auto':'NoAutoReplay'};recovery={'absent':'NoAbortFromAbsence','premature':'NoAbortFromAbsence','stale':'NoFalseProof','payload':'NoFalseProof','replay':'NoAutoReplay','goexit':'NoLostHandles'};rows=[]
for name,root,negative,positives in [('core',R/'coreformal',core,{'same','different','guard-fixed','guard-adaptive'}),('recovery',R/'recovery/recoveryformal',recovery,{'observe','lifecycle'})]:
 assert {p.stem for p in root.glob('*.cfg')}==positives|{'broken-'+n for n in negative},'formal manifest'
 for cfg in sorted(root.glob('*.cfg')):
  expected=negative.get(cfg.stem.removeprefix('broken-'))if cfg.stem.startswith('broken-')else None
  mod=('Guard'if'guard'in cfg.stem else'Recovery')if name=='core'else('Lifecycle'if cfg.stem in ['lifecycle','broken-goexit']else'Observe')
  with tempfile.TemporaryDirectory()as tmp:r=subprocess.run(['java','-Xmx512m','-cp',str(jar),'tlc2.TLC','-workers','1','-seed','1','-noGenerateSpecTE','-metadir',tmp,'-config',str(cfg),str(root/(mod+'.tla'))],capture_output=True,text=True,timeout=60)
  raw=r.stdout+r.stderr;(out/(name+'-'+cfg.stem+'.log')).write_text(raw);ok=(r.returncode==0 and'No error has been found'in raw)if expected is None else(r.returncode==12 and'Invariant '+expected+' is violated'in raw);rows.append({'name':name+'/'+cfg.name,'status':'PASS'if ok else'FAIL','exit_code':r.returncode,'expected':expected})
summary={'status':'PASS'if all(r['status']=='PASS'for r in rows)else'FAIL','checks':rows};(out/'summary.json').write_text(json.dumps(summary,indent=2)+'\n');print(json.dumps(summary));raise SystemExit(summary['status']!='PASS')
