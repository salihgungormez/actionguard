import copy,json,struct,unittest
from oracle import validate,digest,key,micros,validate_uncertainty

def fixture():
 p={'token':{'epoch':1},'contract_digest':'contract','contract_ir':{'operations':[{'kind':'add_counter','resource':'credits','keys':[{'op':'param','name':'account'}],'delta':{'op':'sub','args':[{'op':'literal','value':'0'},{'op':'param','name':'amount'}]}}]}}
 raw=json.dumps(p).encode();pd=digest('actionguard.postgres/v1',raw)
 i={'tenant':'tenant','plan_digest':pd,'parameters':[{'name':'account','value':'a'},{'name':'amount','value':'1'}]};iraw=json.dumps(i).encode()
 request={'tenant_id':'tenant','request_key':'key','request_identity':'\\x'+iraw.hex(),'plan':'\\x'+raw.hex(),'plan_digest':pd,'fingerprint':digest('actionguard.request/v1',iraw),'catalog_epoch':1,'contract_digest':'contract','status':'committed'}
 return {'requests':[request],'r_credits':[{'tenant_id':'tenant','key_tuple':'\\x'+(struct.pack('>II',1,1)+b'a').hex(),'value':4}],'r_calendar':[]}
class Oracle(unittest.TestCase):
 def test_positive(self):self.assertEqual(list(validate(fixture(),{('tenant',('a',)):5}).values()),['committed'])
 def test_corruption_controls(self):
  for mutate in [lambda r:r['r_credits'][0].update(value=3),lambda r:r['requests'].clear(),lambda r:r['requests'].append(copy.deepcopy(r['requests'][0])),lambda r:r['requests'][0].update(fingerprint='forged'),lambda r:r['requests'][0].update(catalog_epoch=2),lambda r:r['r_credits'][0].update(tenant_id='other')]:
   r=fixture();mutate(r)
   with self.assertRaises(ValueError):validate(r,{('tenant',('a',)):5})
 def test_integer_time_and_key_boundaries(self):
  self.assertEqual(micros('2026-12-12T15:00:00+03:00'),micros('2026-12-12T12:00:00Z'))
  self.assertEqual(micros('2026-12-12T12:00:00.000001Z')-micros('2026-12-12T12:00:00Z'),1)
  with self.assertRaises(ValueError):key('\\x00000001000000016100')
def ranges_fixture(overlap=False):
 rows=fixture()
 for n,(lo,hi)in enumerate([('12:00:00','13:00:00'),('12:30:00'if overlap else'13:00:00','14:00:00')]):
  p={'token':{'epoch':1},'contract_digest':'calendar','contract_ir':{'operations':[{'kind':'reserve_interval','resource':'calendar','keys':[{'op':'param','name':'artist'}],'start':{'op':'param','name':'start'},'end':{'op':'param','name':'end'}}]}}
  raw=json.dumps(p).encode();pd=digest('actionguard.postgres/v1',raw)
  i={'tenant':'tenant','plan_digest':pd,'parameters':[{'name':'artist','value':'a'},{'name':'start','value':'2026-12-12T'+lo+'Z'},{'name':'end','value':'2026-12-12T'+hi+'Z'}]};iraw=json.dumps(i).encode()
  r={'tenant_id':'tenant','request_key':'reserve'+str(n),'request_identity':'\\x'+iraw.hex(),'plan':'\\x'+raw.hex(),'plan_digest':pd,'fingerprint':digest('actionguard.request/v1',iraw),'catalog_epoch':1,'contract_digest':'calendar','status':'committed'}
  rows['requests'].append(r)
  rows['r_calendar'].append({'tenant_id':'tenant','key_tuple':rows['r_credits'][0]['key_tuple'],'request_key':r['request_key'],'operation_index':0,'during':'["2026-12-12 '+lo+'+00","2026-12-12 '+hi+'+00")'})
 return rows
class Intervals(unittest.TestCase):
 def test_adjacent(self):validate(ranges_fixture(),{('tenant',('a',)):5})
 def test_overlapping_receipts_are_not_safe(self):
  with self.assertRaisesRegex(ValueError,'overlapping'):validate(ranges_fixture(True),{('tenant',('a',)):5})
 def test_effect_and_boundary_controls(self):
  for mutate in [lambda r:r['r_calendar'].pop(),lambda r:r['r_calendar'][0].update(during=r['r_calendar'][0]['during'][:-1]+']')]:
   rows=ranges_fixture();mutate(rows)
   with self.assertRaises(ValueError):validate(rows,{('tenant',('a',)):5})
class Uncertainty(unittest.TestCase):
 def data(self):
  rows=fixture();r=rows['requests'][0];i=json.loads(bytes.fromhex(r['request_identity'][2:]));q={'Quarantined':1,'Outstanding':1,'Closed':True,'ChargedBytes':32768,'Policy':'pairwise'}
  result={'status':'unknown','automatic_retry_eligible':False,'admission_attempts':1,'business_attempts':1,'fingerprint':r['fingerprint'],'plan_digest':r['plan_digest']}
  return {'failed':False,'stage':'explicit_resume_completed','rows':rows,'outcome':result,'server_commit_seen':False,'observation':{'status':'unknown'},'explicit_resume':{'status':'committed'},'intentions':[{'request_key':'uncertain','fingerprint':r['fingerprint'],'plan_digest':r['plan_digest'],'inputs':{p['name']:p['value']for p in i['parameters']}}],'quarantine_after_return':dict(q),'quarantine_after_observe':dict(q),'quarantine_after_explicit_resume':dict(q),'original_owner_rejected':{'status':'rejected','admission_attempts':0,'business_attempts':0}}
 def test_positive(self):validate_uncertainty(self.data(),'TestCoreCommitUncertainty/v1/pairwise/before_send')
 def test_original_defect_detected(self):
  for field in ['quarantine_after_return','quarantine_after_observe','quarantine_after_explicit_resume']:
   d=self.data();d[field]['Quarantined']=0
   with self.assertRaisesRegex(ValueError,'sticky'):validate_uncertainty(d,'TestCoreCommitUncertainty/v1/pairwise/before_send')
 def test_replay_and_failed_capture_controls(self):
  for mutate in [lambda d:d.update(failed=True),lambda d:d['outcome'].update(automatic_retry_eligible=True),lambda d:d['original_owner_rejected'].update(business_attempts=1),lambda d:d['intentions'][0]['inputs'].update(amount='2')]:
   d=self.data();mutate(d)
   with self.assertRaises(ValueError):validate_uncertainty(d,'TestCoreCommitUncertainty/v1/pairwise/before_send')
if __name__=='__main__':unittest.main()
