#!/usr/bin/env python3
"""Explicit local-only Docker project. No automatic cleanup of volumes."""
import argparse,hashlib,os,secrets,subprocess
from pathlib import Path
R=Path(__file__).resolve().parents[1];S=R/'.dev-secrets';project='actionguard-'+hashlib.sha256(str(R).encode()).hexdigest()[:12]
def call(*args):subprocess.run(['docker','compose','-p',project,*args],cwd=R,check=True)
def main():
 p=argparse.ArgumentParser();p.add_argument('command',choices=['init','up','down','config','example']);a=p.parse_args()
 if a.command=='init':
  S.mkdir(mode=0o700,exist_ok=False);owner=secrets.token_hex(32);runtime=secrets.token_hex(32)
  data={'pg-password':owner,'runtime-password':runtime,'owner-dsn':f'host=db port=5432 user=ag_owner password={owner} dbname=actionguard_test sslmode=disable','runtime-dsn':f'host=db port=5432 user=ag_runtime password={runtime} dbname=actionguard_test sslmode=disable','api-token':secrets.token_hex(32)}
  for n,v in data.items():
   fd=os.open(S/n,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
   with os.fdopen(fd,'w')as f:f.write(v+'\n')
  subprocess.run(['openssl','req','-x509','-newkey','rsa:2048','-nodes','-keyout',str(S/'key.pem'),'-out',str(S/'cert.pem'),'-days','7','-subj','/CN=localhost','-addext','subjectAltName=DNS:localhost,IP:127.0.0.1'],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
  # Compose local file-backed secrets must be readable by the container UID;
  # their containing host directory remains0700. Never use production secrets.
  for f in S.iterdir():f.chmod(0o444)
  call('up','-d','--wait','db');call('--profile','setup','run','--rm','provision');print('Provisioned fresh owned dev project; volumes preserved on down.')
 elif a.command=='up':call('up','-d','--build','engine')
 elif a.command=='down':call('down')
 elif a.command=='example':
  import json,shutil
  r=subprocess.run(['docker','compose','-p',project,'logs','--no-log-prefix','engine'],cwd=R,capture_output=True,text=True,check=True)
  frames=[json.loads(l)for l in r.stdout.splitlines()if l.startswith('{')];plans=next(f['configured_plans']for f in reversed(frames)if 'configured_plans'in f)
  env=os.environ.copy();env.update({'NODE_EXTRA_CA_CERTS':str(S/'cert.pem'),'AG_CORE_HTTP_URL':'https://localhost:8443','AG_CORE_TOKEN':(S/'api-token').read_text().strip(),'AG_CORE_CREDIT_PLAN':plans['CREDIT'],'AG_CORE_APPOINTMENT_PLAN':plans['APPOINTMENT'],'AG_EXAMPLE_RUN_ID':secrets.token_hex(6)})
  subprocess.run([shutil.which('node')or'/opt/homebrew/bin/node','--experimental-strip-types','sdk/native-example.mjs'],cwd=R,env=env,check=True)

 else:call('config','--quiet')
if __name__=='__main__':main()
