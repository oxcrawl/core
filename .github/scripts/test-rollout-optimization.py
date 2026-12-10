from pathlib import Path
import json,os,signal,subprocess,unittest

SCRIPTS=Path(__file__).resolve().parent
class RolloutTest(unittest.TestCase):
 def migrate(self, task):
  return json.loads(subprocess.check_output(['jq','--rawfile','supervisor',str(SCRIPTS/'worker-supervisor.sh'),'-f',str(SCRIPTS/'optimize-task.jq')],input=json.dumps(task),text=True))
 def test_legacy_commands_and_custom_configuration(self):
  task={'containerDefinitions':[]}
  for i,name in enumerate(['admit','fetch-0','browser','worker']):
   binary='crawl4rs-worker' if i%2 else 'oxcrawl-worker'
   task['containerDefinitions'].append({'name':name,'entryPoint':['/bin/sh','-c'],'command':[f'i=0; while [ $i -lt 90 ]; do {binary} serve --bind 127.0.0.1:8081 && exit 0; i=$((i+1)); sleep 2; done; exit 1'],'environment':[{'name':'KEEP','value':'yes'}]})
  task['containerDefinitions'] += [{'name':'gateway','command':['serve']},{'name':'fetch-custom','entryPoint':['/bin/sh','-c'],'command':['custom-worker']}]
  result=self.migrate(task)
  for old,new in zip(task['containerDefinitions'][:4],result['containerDefinitions'][:4]):
   self.assertEqual(new['stopTimeout'],60)
   self.assertEqual(new['environment'],old['environment'])
   self.assertEqual(new['command'][1],'worker-supervisor')
   self.assertEqual(new['command'][3:],['serve','--bind','127.0.0.1:8081'])
  self.assertEqual(result['containerDefinitions'][4:],task['containerDefinitions'][4:])
  self.assertEqual(self.migrate(result),result)
 def test_term_reaches_worker_and_waits_for_drain(self):
  code="""import signal
import time

def drain(*_):
    time.sleep(0.2)
    print('DRAINED', flush=True)
    raise SystemExit(0)

signal.signal(signal.SIGTERM, drain)
print('READY', flush=True)
# Avoid blocking indefinitely if a signal arrives just before the wait.
while True:
    time.sleep(0.01)
"""
  proc=subprocess.Popen(['/bin/sh',str(SCRIPTS/'worker-supervisor.sh'),'python3','-u','-c',code],stdout=subprocess.PIPE,text=True,start_new_session=True)
  try:
   self.assertEqual(proc.stdout.readline().strip(),'READY')
   proc.send_signal(signal.SIGTERM)
   output=proc.communicate(timeout=3)[0]
   self.assertEqual(proc.returncode,0)
   self.assertIn('DRAINED',output)
  finally:
   if proc.poll() is None: os.killpg(proc.pid,signal.SIGKILL);proc.wait()
 def test_success_is_not_restarted(self):
  proc=subprocess.run(['/bin/sh',str(SCRIPTS/'worker-supervisor.sh'),'sh','-c','echo success'],capture_output=True,text=True,timeout=3)
  self.assertEqual(proc.returncode,0)
  self.assertEqual(proc.stdout,'success\n')
if __name__=='__main__': unittest.main()
