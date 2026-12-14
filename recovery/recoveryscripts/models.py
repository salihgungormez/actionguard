import hashlib,json,re,subprocess,sys,tempfile,time
from pathlib import Path
R=Path(__file__).resolve().parents[1];JAR=Path('/Users/salihgungormez/tools/tla/tla2tools.jar')
def main(out):
 out.mkdir(parents=True,exist_ok=False);rows=[];expected={'broken-absent':'NoAbortFromAbsence','broken-premature':'NoAbortFromAbsence','broken-stale':'NoFalseProof','broken-payload':'NoFalseProof','broken-replay':'NoAutoReplay','broken-goexit':'NoLostHandles'}
 for cfg in sorted((R/'recoveryformal').glob('*.cfg')):
  module='Lifecycle'if cfg.stem in ['lifecycle','broken-goexit']else'Observe';target=expected.get(cfg.stem);start=time.monotonic_ns()
  with tempfile.TemporaryDirectory()as tmp:
   cmd=['java','-Xmx512m','-cp',str(JAR),'tlc2.TLC','-workers','1','-seed','1','-noGenerateSpecTE','-metadir',tmp,'-config',str(cfg),str(R/'recoveryformal'/(module+'.tla'))];p=subprocess.run(cmd,capture_output=True,text=True,timeout=90)
  raw=p.stdout+p.stderr;(out/(cfg.stem+'.log')).write_text(raw);m=re.search(r'([\d,]+) states generated, ([\d,]+) distinct states found',raw);ok=(p.returncode==12 and'Invariant '+target+' is violated'in raw)if target else(p.returncode==0 and'No error has been found'in raw)
  row={'config':cfg.name,'module':module,'expected':target,'status':'PASS'if ok else'FAIL','exit_code':p.returncode,'generated':int(m[1].replace(',',''))if m else None,'distinct':int(m[2].replace(',',''))if m else None,'elapsed_ns':time.monotonic_ns()-start,'command':cmd};rows.append(row);print(json.dumps(row),flush=True)
 s={'status':'PASS'if all(x['status']=='PASS'for x in rows)else'FAIL','rows':rows,'jar_sha256':hashlib.sha256(JAR.read_bytes()).hexdigest(),'sources':{p.name:hashlib.sha256(p.read_bytes()).hexdigest()for p in sorted((R/'recoveryformal').glob('*'))if p.is_file()}};(out/'summary.json').write_text(json.dumps(s,indent=2)+'\n');return s['status']=='PASS'
if __name__=='__main__':raise SystemExit(0 if main(Path(sys.argv[1]))else 1)
