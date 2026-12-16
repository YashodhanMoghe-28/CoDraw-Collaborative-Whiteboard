"""Real multicast smoke test with two voters and no seed addresses."""
import asyncio
import subprocess
import sys
import tempfile
from pathlib import Path
import aiohttp
from integration import free_port, ROOT

async def main():
    with tempfile.TemporaryDirectory() as tmp:
        procs=[];http=[free_port(),free_port()];udp=free_port();logs=[]
        try:
            for i in range(2):
                log=open(Path(tmp)/f'{i}.log','w');logs.append(log)
                procs.append(subprocess.Popen([sys.executable,str(ROOT/'server.py'),'--id',str(i+1),'--advertise','127.0.0.1','--http-port',str(http[i]),'--peer-port',str(free_port()),'--discovery-port',str(udp),'--heartbeat','.2','--timeout','1.2','--rpc-timeout','.4','--data-dir',str(Path(tmp)/str(i))],stdout=log,stderr=subprocess.STDOUT))
            async with aiohttp.ClientSession() as session:
                for _ in range(60):
                    await asyncio.sleep(.25)
                    try:
                        async with session.get(f'http://127.0.0.1:{http[1]}/status') as r:s=await r.json()
                        if s['leader_id'] is not None and 1 in s['peers'] and len(s['voters']) == 2:
                            print('PASS UDP multicast: hosts discovered without configured seed IP addresses');return
                    except aiohttp.ClientError:pass
            for f in logs: f.flush()
            for file in Path(tmp).glob('*.log'): print(file.read_text()[-4000:])
            raise AssertionError('Multicast discovery did not converge in 15 seconds')
        finally:
            for p in procs:
                p.kill();p.wait()
            for f in logs:f.close()

if __name__=='__main__':asyncio.run(main())
