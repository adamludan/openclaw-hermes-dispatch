import json, subprocess, time, sys
KEY='/root/.openclaw/workspace/downloads/1a298772-46c2-8ca3-8000-0000589cbaad_telecom.pem'
SSH=['ssh','-i',KEY,'-o','IdentitiesOnly=yes','-o','BatchMode=yes','-o','ConnectTimeout=10','root@100.104.188.93']
SD='/var/lib/command-worker/p2a_real_w5d3052740a11'
CMD='python3 -B /opt/command-worker-ops/p2a_real/p2a_remote_setup.py status --state-dir '+SD
last=None; t0=time.time()
while time.time()-t0 < 780:
    try:
        r=subprocess.run(SSH+[CMD],capture_output=True,text=True,timeout=25)
        d=json.loads(r.stdout)
        rs=d.get('runner_status.json') or {}; gs=d.get('guard_status.json') or {}
        cur=(rs.get('state'),rs.get('final_status'),rs.get('physical_runs'),rs.get('api_calls'),gs.get('state'),d.get('result_exists'))
        if cur!=last:
            print(json.dumps({'elapsed':round(time.time()-t0,1),'runner':rs,'guard_state':gs.get('state'),'result_exists':d.get('result_exists')},default=str),flush=True)
            last=cur
        if d.get('result_exists'):
            print('REMOTE_RESULT_READY',flush=True); sys.exit(0)
    except Exception as e:
        print('monitor_read_error',type(e).__name__,flush=True)
    time.sleep(5)
print('MONITOR_TIMEOUT',flush=True); sys.exit(2)
