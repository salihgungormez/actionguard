"""Isolated child resource measurement; no compiler/process-tree conflation."""
import json,resource,subprocess,sys,time
before=resource.getrusage(resource.RUSAGE_CHILDREN);start=time.monotonic_ns();p=subprocess.run([sys.argv[1],'-test.run=^TestReleaseMemoryProbe$','-test.count=1','-test.v']);after=resource.getrusage(resource.RUSAGE_CHILDREN)
raw=after.ru_maxrss;rss=raw if sys.platform=='darwin'else raw*1024 if sys.platform.startswith('linux')else None
print(json.dumps({'scope':'single Go test process with128net.Pipe connections and1MiB buffers; no PostgreSQL/TLS','elapsed_ns':time.monotonic_ns()-start,'child_exit_code':p.returncode,'raw_ru_maxrss':raw,'rss_bytes':rss,'platform':sys.platform,'prior_child_maxrss':before.ru_maxrss}),flush=True)
raise SystemExit(p.returncode or (1 if rss is None or before.ru_maxrss!=0 else 0))
