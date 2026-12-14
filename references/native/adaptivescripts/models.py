import json,hashlib,re,subprocess,tempfile,time,sys
from pathlib import Path
R=Path(__file__).resolve().parents[1];J=Path('/Users/salihgungormez/tools/tla/tla2tools.jar')
def run(out):
 out.mkdir(parents=True,exist_ok=False);rows=[];expected={'overlap':'SingleEpoch','release':'CoveredInvocation','unknown':'UncertaintyBarrier','capacity':'Capacity','cancel':'CanceledNotDispatched','oscillation':'Dwell','starvation':'temporal'}
 for cfg in sorted((R/'adaptiveformal').glob('*.cfg')):
  name=cfg.stem;target=expected.get(name.removeprefix('broken-'))if name.startswith('broken-')else None;module='Fairness'if name in('fair','broken-starvation')else'Epoch';start=time.monotonic_ns()
  with tempfile.TemporaryDirectory()as tmp:
   cmd=['java','-Xmx768m','-cp',str(J),'tlc2.TLC','-workers','1','-seed','1','-noGenerateSpecTE','-metadir',tmp,'-config',str(cfg),str(R/'adaptiveformal'/(module+'.tla'))];r=subprocess.run(cmd,text=True,capture_output=True,timeout=120)
  text=r.stdout+r.stderr;(out/(name+'.log')).write_text(text);states=re.search(r'([\d,]+) states generated, ([\d,]+) distinct states found',text)
  ok=r.returncode==13 and'Temporal property EventuallyOld was violated'in text if target=='temporal'else(r.returncode==12 and('Invariant '+target+' is violated')in text if target else r.returncode==0 and'No error has been found'in text)
  row={'config':cfg.name,'expected':target,'exit_code':r.returncode,'status':'PASS'if ok else'FAIL','elapsed_ns':time.monotonic_ns()-start,'generated':int(states[1].replace(',',''))if states else None,'distinct':int(states[2].replace(',',''))if states else None};rows.append(row);print(json.dumps(row),flush=True)
 s={'status':'PASS'if all(x['status']=='PASS'for x in rows)else'FAIL','rows':rows,'jar_sha256':hashlib.sha256(J.read_bytes()).hexdigest(),'sources':{p.name:hashlib.sha256(p.read_bytes()).hexdigest()for p in(R/'adaptiveformal').glob('*')}};(out/'summary.json').write_text(json.dumps(s,indent=2)+'\n');return s['status']=='PASS'
if __name__=='__main__':raise SystemExit(0 if run(Path(sys.argv[1]))else 1)
