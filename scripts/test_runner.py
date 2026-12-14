import tempfile,unittest,json,subprocess,sys
from pathlib import Path
from check import acquire_lock
from native_manifest import release_native
class Runner(unittest.TestCase):
 def test_exclusive_coordination(self):
  with tempfile.TemporaryDirectory()as d:
   p=Path(d)/'lock';one=acquire_lock(p)
   try:
    with self.assertRaises(BlockingIOError):acquire_lock(p)
   finally:one.close()
   two=acquire_lock(p);two.close()
 def test_native_manifest(self):
  names=release_native();self.assertEqual(len(names),56);self.assertEqual(len(set(names)),56);self.assertEqual(sum(n.startswith('TestReleaseTLSPostgres/')for n in names),8)
 def test_benchmark_gate(self):
  root=Path(__file__).resolve().parents[1]
  p=subprocess.run([sys.executable,str(root/'scripts/benchmark_plan.py'),'run'],capture_output=True,text=True)
  self.assertEqual(p.returncode,2);d=json.loads(p.stdout);self.assertEqual(d['status'],'PLAN_ONLY_EXECUTION_BLOCKED');self.assertFalse(d['capacity_blocker']['fits']);self.assertEqual(len(d['targets']),47)
