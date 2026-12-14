#!/usr/bin/env python3
"""Portable staged-release correctness runner; no performance qualification."""
import fcntl
import argparse,datetime,hashlib,json,os,shutil,subprocess,sys,time,signal
from pathlib import Path
R=Path(__file__).resolve().parents[1];sys.path.insert(0,str(R/'scripts'));from native_manifest import release_native

def acquire_lock(path):
 path=Path(path);path.parent.mkdir(parents=True,exist_ok=True);f=path.open('a+')
 try:fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
 except BlockingIOError:f.close();raise
 return f

def terminate_owned(p):
 if p.poll()is not None:return
 try:os.killpg(p.pid,signal.SIGTERM)
 except ProcessLookupError:return
 try:p.wait(timeout=15)
 except subprocess.TimeoutExpired:
  try:os.killpg(p.pid,signal.SIGKILL)
  except ProcessLookupError:pass
  p.wait(timeout=10)

def main():
 a=argparse.ArgumentParser();a.add_argument('--profile',choices=['local','native'],default='local');a.add_argument('--go',action='append');a.add_argument('--node',default=shutil.which('node')or'/opt/homebrew/bin/node');a.add_argument('--tsc');a.add_argument('--tla');a.add_argument('--offline',action='store_true');a.add_argument('--dsn');a.add_argument('--allow-dedicated-db',action='store_true');args=a.parse_args()
 gos=args.go or[shutil.which('go')or'/opt/homebrew/bin/go']
 if args.profile=='native'and(not args.dsn or not args.allow_dedicated_db):a.error('native requires dedicated test DSN and --allow-dedicated-db')
 shared=R.parent/'actionguard-experiments/overnight/CAMPAIGN.lock'
 lockpath=shared if shared.exists()else R/'evidence/CAMPAIGN.lock'
 try:lock=acquire_lock(lockpath)
 except BlockingIOError:print(json.dumps({'status':'BLOCKED','reason':'another coordinated campaign is active','lock':str(lockpath)}));return 2
 out=R/'evidence'/datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%S%fZ');out.mkdir(parents=True);rows=[]
 env=os.environ.copy();env['GOPATH']=str(Path.home()/'go');env['GOMODCACHE']=str(Path.home()/'go/pkg/mod');env['CGO_ENABLED']='1'
 if args.offline:env['GOPROXY']='off'
 env.update({'GOTOOLCHAIN':'local','GOWORK':'off','GOFLAGS':'','ACTIONGUARD_NODE':args.node,'PQGO_DEBUG':'0'})
 def sources():return{str(p.relative_to(R)):hashlib.sha256(p.read_bytes()).hexdigest()for p in R.rglob('*')if p.is_file()and not any(x in ['evidence','__pycache__','node_modules','.dev-secrets','.git','.env']for x in p.relative_to(R).parts)}
 before=sources();(out/'source-before.json').write_text(json.dumps(before,indent=2)+'\n')
 def run(name,cmd,cwd=R,expected=(),timeout=240):
  histories=out/(name+'-histories');histories.mkdir();env['ACTIONGUARD_HISTORY_DIR']=str(histories);start=time.monotonic_ns()
  with(out/(name+'.log')).open('x')as log:
   p=subprocess.Popen([str(c)for c in cmd],cwd=cwd,env=env,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
   try:code=p.wait(timeout=timeout)
   except subprocess.TimeoutExpired:terminate_owned(p);code=-1
   except BaseException:terminate_owned(p);raise
  raw=(out/(name+'.log')).read_text();ev=[]
  for line in raw.splitlines():
   try:j=json.loads(line)
   except ValueError:continue
   if isinstance(j,dict)and'Action'in j:ev.append(j)
  passes=[e['Test']for e in ev if e.get('Action')=='pass'and e.get('Test')];runs=[e['Test']for e in ev if e.get('Action')=='run'and e.get('Test')];missing=[n for n in expected if passes.count(n)!=1 or runs.count(n)!=1];skips=[e.get('Test')for e in ev if e.get('Action')=='skip'and e.get('Test')];ok=code==0 and not missing and not skips and'(cached)'not in raw
  row={'name':name,'status':'PASS'if ok else'FAIL','argv':[str(c)for c in cmd],'exit_code':code,'elapsed_ns':time.monotonic_ns()-start,'missing':missing,'skips':skips};rows.append(row);print(json.dumps(row),flush=True);return ok
 try:
  if not run('oracle-tests',[sys.executable,'-m','unittest','discover','-s',str(R/'scripts'),'-p','test_*.py']):raise RuntimeError('oracle controls failed')
  for i,go in enumerate(gos):
   env['GOCACHE']='/tmp/ag-release-'+str(i)
   for label,cmd in [('race',[go,'test','-json','-race','-count=1','./...']),('vet',[go,'vet','-tags','postgres','./...']),('native-compile',[go,'test','-json','-tags','postgres','-count=1','-run','^$','./...'])]:
    if not run(f'go{i}-{label}',cmd):raise RuntimeError('Go correctness failed')
   for target,pkg in [('FuzzHTTPEnvelope','./transport'),('FuzzCanonicalIntent','./intent'),('FuzzConnectionLifecycle','./transport')]:
    if not run(f'go{i}-fuzz-'+target,[go,'test','-run','^$','-fuzz','^'+target+'$','-fuzztime=2s','-parallel=2',pkg]):raise RuntimeError('fuzz failed')
   if not run(f'go{i}-reference-regressions',[go,'test','-json','-race','-count=1','./...'],R/'references/native'):raise RuntimeError('reference regressions failed')
   if not run(f'go{i}-memory-build',[go,'test','-c','-o',out/f'memory-{i}.test','./transport']):raise RuntimeError('memory probe build')
   if not run(f'go{i}-rss',[sys.executable,R/'scripts/memory.py',out/f'memory-{i}.test']):raise RuntimeError('memory probe')
  if not run('sdk-runtime',[args.node,'--experimental-strip-types','--test','client.test.mjs'],R/'sdk'):raise RuntimeError('SDK runtime')
  if args.tsc:
   if not run('sdk-types',[args.node,args.tsc,'--project',R/'sdk/tsconfig.json']):raise RuntimeError('SDK strict compilation')
  else:rows.append({'name':'sdk-types','status':'BLOCKED','reason':'provide --tsc path; no unverified download'})
  if args.tla:
   if not run('models',[sys.executable,R/'scripts/models.py',args.tla,out/'models']):raise RuntimeError('formal checks failed')
  else:rows.append({'name':'models','status':'BLOCKED','reason':'provide --tla'})
  if args.profile=='native':
   env['ACTIONGUARD_TEST_DSN']=args.dsn
   if not run('native-preflight',[gos[0],'run','./cmd/test-preflight']):
    raw=(out/'native-preflight.log').read_text();rows[-1]['status']='BLOCKED'if'"status":"BLOCKED"'in raw else'FAIL';raise RuntimeError('native preflight unavailable; no database tests executed')
   # Caller explicitly authorizes isolated schemas on a dedicated test server.
   # These tests never restart any server; accepted owned-restart evidence stays
   # separate. The new change is listener lifecycle, not a storage protocol.
   for i,go in enumerate(gos):
    ok=run(f'go{i}-native',[go,'test','-json','-race','-p','1','-count=1','-tags','postgres','-run','^(TestCoreCommitUncertainty|TestCorePendingQuarantine|TestCoreProcessRecovery|TestCoreCatalogFencing|TestCoreHTTPPostgres|TestCoreNativeCancellation|TestReleaseTLSPostgres)$','./core','./transport'],expected=release_native())
    if ok:run(f'go{i}-oracle',[sys.executable,R/'scripts/oracle.py',out/(f'go{i}-native-histories')])
 except Exception as e:
  (out/'failure.txt').write_text(str(e)+'\n')
  if not any(r['status']in ['FAIL','BLOCKED']for r in rows):rows.append({'name':'runner','status':'FAIL','reason':str(e)})
 after=sources();(out/'source-after.json').write_text(json.dumps(after,indent=2)+'\n');rows.append({'name':'source-stability','status':'PASS'if before==after else'FAIL'});status='FAIL'if any(r['status']=='FAIL'for r in rows)else'BLOCKED'if any(r['status']=='BLOCKED'for r in rows)else'PASS';(out/'summary.json').write_text(json.dumps({'status':status,'profile':args.profile,'checks':rows,'scope':'V1.2 staged release candidate; not CoreV1.1 seal or performance acceptance','phase4a':'FAILED OPEN UNSEALED','H1-H5':'UNTESTED'},indent=2)+'\n');(out/'hashes.json').write_text(json.dumps({str(p.relative_to(out)):hashlib.sha256(p.read_bytes()).hexdigest()for p in out.rglob('*')if p.is_file()},indent=2)+'\n');print(out);print(status);return status!='PASS'
if __name__=='__main__':raise SystemExit(main())
