"""Independent finite fixture oracle: no Go compiler/executor imports or calls."""
import collections,csv,datetime,hashlib,json,re,struct,sys
from pathlib import Path
from native_manifest import release_native as expected_native

def require(ok,why):
 if not ok:raise ValueError(why)
def digest(domain,raw):return 'sha256:'+hashlib.sha256(domain.encode()+b'\0'+raw).hexdigest()
def key(raw):
 b=bytes.fromhex(raw[2:]);require(len(b)>=4,'key header');n=struct.unpack('>I',b[:4])[0];pos=4;parts=[]
 for _ in range(n):
  require(pos+4<=len(b),'key size');size=struct.unpack('>I',b[pos:pos+4])[0];pos+=4;require(pos+size<=len(b),'key component');parts.append(b[pos:pos+size].decode());pos+=size
 require(pos==len(b),'key trailing');return tuple(parts)
def micros(text):
 text=re.sub(r'([+-]\d{2})$',r'\1:00',text.replace('Z','+00:00'));v=datetime.datetime.fromisoformat(text);require(v.tzinfo is not None,'missing timezone');d=v-datetime.datetime(1970,1,1,tzinfo=datetime.timezone.utc);return d.days*86400000000+d.seconds*1000000+d.microseconds
def value(e,params):
 if e['op']=='param':return params[e['name']]
 if e['op']=='literal':return e['value']
 # The core fixtures use only the fixed mathematical expression 0 - amount.
 if e['op']=='sub':
  a,b=e['args'];require(a['op']=='literal'and a['value']=='0'and b['op']=='param','unsupported oracle subtraction');return -int(params[b['name']])
 raise ValueError('unsupported oracle expression')
def validate(rows,initial):
 require(set(rows)=={'requests','r_credits','r_calendar'},'table inventory')
 counters=dict(initial);identities=set();expected=[];receipts={}
 for r in rows['requests']:
  identity=(r['tenant_id'],r['request_key']);require(identity not in identities,'duplicate identity');identities.add(identity)
  iraw=bytes.fromhex(r['request_identity'][2:]);praw=bytes.fromhex(r['plan'][2:]);i=json.loads(iraw);p=json.loads(praw)
  require(digest('actionguard.request/v1',iraw)==r['fingerprint']and digest('actionguard.postgres/v1',praw)==r['plan_digest'],'digest binding')
  require(i['tenant']==r['tenant_id']and i['plan_digest']==r['plan_digest']and r['catalog_epoch']==p['token']['epoch']and r['contract_digest']==p['contract_digest'],'catalog identity binding')
  params={x['name']:x['value']for x in i['parameters']};require(len(params)==len(i['parameters']),'duplicate parameters')
  require(r['status']in ['accepted','committed'],'receipt status');receipts[r['fingerprint']]=r['status']
  if r['status']!='committed':continue
  for n,op in enumerate(p['contract_ir']['operations']):
   require(op['kind']in ['read_counter','read_reservations','add_counter','reserve_interval'],'unsupported operation')
   physical=(r['tenant_id'],tuple(value(x,params)for x in op['keys']))
   if op['kind']=='add_counter':
    require(op['resource']=='credits'and physical in counters,'counter footprint');counters[physical]+=int(value(op['delta'],params))
   if op['kind']=='reserve_interval':
    require(op['resource']=='calendar','interval storage');expected.append((*physical,r['request_key'],n,micros(value(op['start'],params)),micros(value(op['end'],params))))
 actual_counters={}
 for r in rows['r_credits']:
  physical=(r['tenant_id'],key(r['key_tuple']));require(physical not in actual_counters,'duplicate counter');actual_counters[physical]=r['value'];require(0<=r['value']<=1000000,'counter bound')
 require(actual_counters==counters,'independent counter arithmetic')
 actual=[]
 for r in rows['r_calendar']:
  text=r['during'];require(text.startswith('[')and text.endswith(')'),'range boundary');lo,hi=next(csv.reader([text[1:-1]]));lo,hi=micros(lo),micros(hi);require(lo<hi,'empty range');actual.append((r['tenant_id'],key(r['key_tuple']),r['request_key'],r['operation_index'],lo,hi))
 require(sorted(actual)==sorted(expected),'receipt/effect correspondence')
 for n,x in enumerate(actual):
  for y in actual[:n]:require(x[:2]!=y[:2]or max(x[-2],y[-2])>=min(x[-1],y[-1]),'overlapping intervals')
 return receipts

def validate_uncertainty(data,name):
 policy=name.split('/')[2];delivered=name.endswith('/after_commit')
 require(data.get('failed')is False and 'snapshot_error'not in data and data['stage']=='explicit_resume_completed','uncertainty evidence incomplete')
 outcome=data['outcome'];require(outcome['status']=='unknown'and not outcome['automatic_retry_eligible']and outcome['admission_attempts']==outcome['business_attempts']==1 and data['server_commit_seen']==delivered,'wire uncertainty classification')
 require(data['observation']['status']==('replayed'if delivered else'unknown')and data['explicit_resume']['status']==('replayed'if delivered else'committed'),'explicit reconciliation/resumption')
 require(len(data['rows']['requests'])==1 and len(data['intentions'])==(2 if name.startswith('TestCorePendingQuarantine/')else 1),'durable identity/intention count')
 record=next(r for r in data['intentions']if r['request_key']=='uncertain');require(record['fingerprint']==outcome['fingerprint']and record['plan_digest']==outcome['plan_digest'],'intention binding')
 identity=json.loads(bytes.fromhex(data['rows']['requests'][0]['request_identity'][2:]));require(record['inputs']=={p['name']:p['value']for p in identity['parameters']},'intention input binding')
 if name.startswith('TestCorePendingQuarantine/'):
  pending=data['pending_outcome'];require(pending['status']=='canceled'and pending['code']=='closed_before_start'and pending['admission_attempts']==pending['business_attempts']==0,'pending work reached database')
  require(data['pending_before_cut']['Queued']==1,'missing pending linearization barrier')
 if policy!='direct':
  for field in ['quarantine_after_return','quarantine_after_observe','quarantine_after_explicit_resume']:
   snapshot=data[field];require(snapshot['Quarantined']==snapshot['Outstanding']==1 and snapshot['Closed']and snapshot['ChargedBytes']>0,'sticky scheduled ownership')
   if policy!='adaptive':require(snapshot['Policy']==policy,'fixed backend changed')
  rejected=data['original_owner_rejected'];require(rejected['status']=='rejected'and rejected['admission_attempts']==rejected['business_attempts']==0,'quarantined owner replayed')


def audit(directory):
 directory=Path(directory);counts=collections.Counter()
 expected_paths={bytes(n,'utf8').hex()+'.json':n for n in expected_native()}
 require({p.name for p in directory.glob('*.json')}==set(expected_paths),'exact history inventory')
 for file,name in expected_paths.items():
  data=json.loads((directory/file).read_text());initial={('tenant',('a',)):5}
  if name.startswith('TestCoreHTTPPostgres/'):initial={('tenant_a',('a',)):5,('tenant_b',('a',)):10}
  if name.startswith('TestReleaseTLSPostgres/'):require(data.get('failed')is False and'snapshot_error'not in data and data.get('tls')is True and data['stage']=='completed'and data['connection_limit']==2,'incomplete actual TLS evidence')
  receipts=validate(data['rows'],initial);counts['histories']+=1;counts['rowsets']+=1
  if name.startswith(('TestCoreCommitUncertainty/','TestCorePendingQuarantine/')):validate_uncertainty(data,name)
  if 'before_resume'in data:validate(data['before_resume'],initial);counts['rowsets']+=1
  def visit(v):
   if isinstance(v,dict):
    if v.get('status')in ['committed','replayed']and'fingerprint'in v:require(receipts.get(v['fingerprint'])=='committed','success lacks committed receipt')
    for x in v.values():visit(x)
   elif isinstance(v,list):
    for x in v:visit(x)
  visit({k:v for k,v in data.items()if k not in ['rows','before_resume']})
 print(json.dumps({'status':'PASS','counts':dict(counts),'violations':0,'scope':'finite fixture snapshots; not a serializability or linearizability proof'},indent=2))
if __name__=='__main__':audit(sys.argv[1])
