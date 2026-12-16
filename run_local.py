"""Start N voter processes for a one-machine demo. Ctrl+C stops every child."""
import argparse
import subprocess
import sys
import time
from pathlib import Path

p=argparse.ArgumentParser()
p.add_argument('--nodes', type=int, default=3)
p.add_argument('--base-http', type=int, default=8001)
p.add_argument('--base-peer', type=int, default=9001)
a=p.parse_args()
if not 1 <= a.nodes <= 50:
    p.error('Use 1–50 demo nodes; practical capacity depends on your machine')
root=Path(__file__).parent
peers=','.join(f'127.0.0.1:{a.base_peer+i}' for i in range(a.nodes))
processes=[]
# Create independent server processes, each with its own ports and data folder.
try:
    for i in range(1,a.nodes+1):
        processes.append(subprocess.Popen([sys.executable,str(root/'server.py'),'--id',str(i),'--advertise','127.0.0.1','--http-port',str(a.base_http+i-1),'--peer-port',str(a.base_peer+i-1),'--no-discovery','--peers',peers,'--data-dir',str(root/'data'/f'local-{a.nodes}'/f'node-{i}')]))
    print(f'Open http://127.0.0.1:{a.base_http} — Ctrl+C stops the cluster.',flush=True)
    while all(p.poll() is None for p in processes):
        time.sleep(.5)
except KeyboardInterrupt:
    pass
finally:
    # Stop child processes when the launcher exits.
    for proc in processes:
        if proc.poll() is None: proc.terminate()
    for proc in processes:
        try: proc.wait(timeout=5)
        except subprocess.TimeoutExpired: proc.kill(); proc.wait()
