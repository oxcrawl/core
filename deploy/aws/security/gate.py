#!/usr/bin/env python3
"""Temporarily pause new public crawl admission; byte-for-byte nginx rollback."""
import sys
import inspect
from gate_template import pause_template
from ops import ROOT,SOURCE_INSTANCE,load,save,ssm_start,ssm_wait

SCRIPT = r'''set -eu
python3 - <<'PYHOST'
import hashlib,json,pathlib,subprocess
_PATCH_FUNCTION_
pause=PAUSE
root=pathlib.Path(HOST_BACKUP_ROOT)
if pause: root.mkdir(parents=True,exist_ok=False,mode=0o700)
live=pathlib.Path('/etc/crawl4rs/nginx/default.conf.template')
backup=root/'admission-template-before'
container_backup=root/'admission-nginx-before'
ids=subprocess.check_output(['docker','ps','-q','--filter','label=com.amazonaws.ecs.container-name=web'],text=True).split()
assert len(ids)==1
cid=ids[0]
if pause:
 assert not backup.exists(), 'admission backup already exists; review journal'
 original=live.read_bytes()
 assert b'core_security_pause' not in original
 backup.write_bytes(original);backup.chmod(0o600)
 container_backup.write_bytes(subprocess.check_output(['docker','exec',cid,'cat','/etc/nginx/conf.d/default.conf']));container_backup.chmod(0o600)
 live.write_bytes(pause_template(original,FIXTURE_MARKER))
else:
 assert backup.exists() and container_backup.exists()
 assert b'core_security_pause' in live.read_bytes()
 live.write_bytes(backup.read_bytes())
command="set -eu; cp /etc/nginx/conf.d/default.conf /tmp/core-security-last-good.conf; envsubst '${GATEWAY_URL}' < /etc/nginx/templates/default.conf.template > /etc/nginx/conf.d/default.conf; if nginx -t; then nginx -s reload; else cp /tmp/core-security-last-good.conf /etc/nginx/conf.d/default.conf; exit 1; fi"
try: subprocess.run(['docker','exec',cid,'/bin/sh','-c',command],check=True)
except Exception:
 live.write_bytes(backup.read_bytes())
 raise
if not pause: assert live.read_bytes()==backup.read_bytes()
print(json.dumps({'admission_paused':pause,'template_sha256':hashlib.sha256(live.read_bytes()).hexdigest()}))
PYHOST
'''


if __name__=="__main__":
    if len(sys.argv)!=2 or sys.argv[1] not in {"pause","resume"}:raise SystemExit("pause or resume required")
    pause=sys.argv[1]=="pause"
    if pause and not (ROOT/'fixture-marker.json').exists():
        import secrets
        save('fixture-marker.json',{'marker':secrets.token_hex(16)})
    marker=load('fixture-marker.json')['marker']
    name="admission-"+sys.argv[1]
    script=SCRIPT.replace("HOST_BACKUP_ROOT",repr("/var/lib/oxcrawl-security-backup/"+ROOT.name)).replace("PAUSE",str(pause)).replace("FIXTURE_MARKER",repr(marker)).replace("_PATCH_FUNCTION_",inspect.getsource(pause_template))
    c=ssm_start(SOURCE_INSTANCE,script,name)
    r=ssm_wait(SOURCE_INSTANCE,c,name,60)
    print(r['StandardOutputContent'].strip())
