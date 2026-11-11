import json,os,pathlib,shutil,subprocess
home=pathlib.Path.home()
source=home/'actions-runner'
base=home/'.local/share/crawl4rs-release-runners'
base.mkdir(parents=True,exist_ok=True)
units=home/'.config/systemd/user';units.mkdir(parents=True,exist_ok=True)
for repo,suffix in [('core','core-1'),('core','core-2'),('crawl4rs-gateway','gateway-1')]:
 root=base/suffix;root.mkdir(mode=0o700,exist_ok=True)
 if not (root/'.runner').exists():
  for directory in ['bin','externals']:
   if not (root/directory).exists():
    subprocess.run(['cp','-a','--reflink=auto',str((source/directory).resolve()),str(root/directory)],check=True)
  for name in ['config.sh','env.sh','run.sh','runsvc.sh','run-helper.sh.template','safe_sleep.sh']:
   if (source/name).exists():shutil.copy2(source/name,root/name)
  token=json.loads(subprocess.check_output(['gh','api','--method','POST',f'repos/crawl4rs/{repo}/actions/runners/registration-token'],text=True))['token']
  result=subprocess.run(['./config.sh','--unattended','--url','https://github.com/crawl4rs/'+repo,'--token',token,'--name','crawl4rs-release-'+suffix,'--labels','crawl4rs-release','--work','_work'],cwd=root,capture_output=True,text=True)
  (root/'configure.log').write_text((result.stdout+result.stderr).replace(token,'[REDACTED]'))
  if result.returncode:raise RuntimeError('Runner configuration failed; inspect '+str(root/'configure.log'))
 unit='crawl4rs-release-'+suffix+'.service'
 (units/unit).write_text('[Unit]\nDescription=Crawl4rs release runner '+suffix+'\nAfter=network-online.target\nWants=network-online.target\n\n[Service]\nType=simple\nWorkingDirectory='+str(root)+'\nExecStart='+str(root/'runsvc.sh')+'\nEnvironment=PATH='+str(home)+"/.local/bin:"+str(home)+'/.cargo/bin:/usr/local/bin:/usr/bin:/bin\nRestart=always\nRestartSec=5\nTimeoutStopSec=300\n\n[Install]\nWantedBy=default.target\n')
 subprocess.run(['systemctl','--user','daemon-reload'],check=True)
 subprocess.run(['systemctl','--user','enable','--now',unit],check=True)
 print('Configured release runner:',repo,suffix,flush=True)
