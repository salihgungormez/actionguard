#!/usr/bin/env python3
"""Prepare complete design space and budgets; never auto-authorize measurement."""
import argparse,hashlib,itertools,json,math,sys
from pathlib import Path
R=Path(__file__).resolve().parents[1];F=R/'benchmarks/frozen'
def main():
 a=argparse.ArgumentParser();a.add_argument('command',choices=['plan','run'],default='plan',nargs='?');a.add_argument('--output');args=a.parse_args()
 for n,h in json.loads((F/'SHA256.json').read_text()).items():assert hashlib.sha256((F/n).read_bytes()).hexdigest()==h,'frozen protocol drift'
 original=json.loads((F/'PREREGISTRATION.json').read_text());d=original['final_design'];targets=[]
 for label in 'ABCDEF':targets.append({'id':'baseline-'+label,'tier':'frozen native/business'if label in 'BC'else'frozen equivalent end-to-end','equivalent':label not in 'BC','adapter':'existing frozen Phase4A runner; final-design extension not validated'})
 targets.append({'id':'admission-v2-legacy-direct','tier':'historical standalone','equivalent':True,'limitation':'known progress limitation; must retain failures'})
 for admission,policy in itertools.product(['v1','v2'],['direct','pairwise','indexed','adaptive']):
  targets.append({'id':f'prelock-{admission}-{policy}','tier':'standalone native components','equivalent':True,'controller':'label raw versus fixed/cohort explicitly'})
  for tier in ['native-no-intent','native-durable-intent','https-go-durable-intent','https-sdk-durable-intent']:
   targets.append({'id':f'core-v1.1-{admission}-{policy}-{tier}','tier':tier,'equivalent':'business/identity guarantees equivalent; intention and transport costs separately labeled','controller':'fixed cohort for pairwise/indexed','adapter':'MISSING_VALIDATED_COMPARISON_ADAPTER'})
 assert len(targets)==47
 traffic=['closed_loop','poisson_0.5','poisson_0.9','poisson_1.2']
 runs=len(targets)*len(d['workloads'])*len(d['clients'])*len(d['pools'])*len(traffic)*len(d['seeds'])*d['independent_repetitions']*2
 estimate=runs*(d['warmup_seconds']+d['measurement_seconds']);projection=22190.6*d['measurement_seconds'];result={'status':'PLAN_ONLY_EXECUTION_BLOCKED','phase4a':'FAILED OPEN UNSEALED','H1-H5':'UNTESTED','frozen_final_design':d,'targets':targets,'design_space':{'targets':47,'toolchains':2,'traffic_levels':traffic,'runs':runs,'nominal_runtime_days_excluding_setup':estimate/86400,'worst_case_records_per_run_at_40000_calls_s':40000*d['measurement_seconds'],'serialized_history_2kib_per_record_is_assumption':True,'disk_per_run_bytes_at_that_rate':40000*d['measurement_seconds']*2048},'capacity_blocker':{'frozen_records':1250000,'final_seconds':60,'projection_at_previous_max':projection,'fits':projection<=1250000},'blockers':['Phase4A qualification FAILED; deferred owner authorization absent','comparison adapters for new targets not implemented/native-validated','durable intention store cap4096unique records cannot sustain long fresh-identity runs; no silent key reuse/GC/cap increase permitted','60s final design exceeds frozen30s collector capacity at previous maximum; new independent capacity amendment required','Core128outstanding versus frozen512queue: reject unqualified open-loop comparisons, never silently constrain competitors','extensive Cartesian design is impractical on one Mac; preregister an exact staged subset BEFORE comparison data','V1.2 release/TLS candidate unaccepted and excluded from accepted Core targets'],'uncertainty':'unchanged run-level10000paired bootstrap/95% intervals; no transaction pseudoreplication','environment':'MacBook; exact CPU/memory/swap/thermal/storage/source/pool/PG manifests and no competing jobs required','unattended':'fail closed on disk/record overflow, incomplete history, interference or child failure; preserve raw outcomes and heartbeats'}
 raw=json.dumps(result,indent=2)+'\n'
 if args.output:Path(args.output).write_text(raw)
 print(raw)
 return 2 if args.command=='run'else 0
if __name__=='__main__':raise SystemExit(main())
