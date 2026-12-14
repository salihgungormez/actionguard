import json,sys
from native_manifest import release_native
raw=open(sys.argv[1]).read();events=[json.loads(l)for l in raw.splitlines()if l.startswith('{')];expected=release_native();passed=[e.get('Test')for e in events if e.get('Action')=='pass'];runs=[e.get('Test')for e in events if e.get('Action')=='run'];assert len(expected)==56 and all(passed.count(n)==runs.count(n)==1 for n in expected);assert not any(e.get('Action')in ['skip','fail']for e in events)and'(cached)'not in raw;print('PASS56native leaves')
