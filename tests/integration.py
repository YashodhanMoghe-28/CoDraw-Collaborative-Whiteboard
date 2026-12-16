"""Real process/TCP/WebSocket checks of dynamic membership and sticky leadership."""
import asyncio
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import aiohttp

ROOT=Path(__file__).resolve().parents[1]

def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1',0));return s.getsockname()[1]

async def scenario():
    with tempfile.TemporaryDirectory() as tmp:
        ids=[1,2,7,12,25]
        ports={i:(free_port(),free_port()) for i in ids}
        processes={};logs={}
        # Seeds supply addresses only; NO voter configuration or node count.
        seeds=','.join(f'127.0.0.1:{ports[i][1]}' for i in ids)
        def start(i):
            logs[i]=open(Path(tmp)/f'{i}.log','a')
            processes[i]=subprocess.Popen([sys.executable,str(ROOT/'server.py'),'--id',str(i),'--advertise','127.0.0.1','--http-port',str(ports[i][0]),'--peer-port',str(ports[i][1]),'--peers',seeds,'--no-discovery','--heartbeat','.2','--timeout','1.2','--rpc-timeout','.4','--data-dir',str(Path(tmp)/str(i))],stdout=logs[i],stderr=subprocess.STDOUT)
        def kill(i):
            processes[i].kill();processes[i].wait();logs[i].close()
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=2)) as session:
            async def status(i):
                try:
                    async with session.get(f'http://127.0.0.1:{ports[i][0]}/status') as r:return await r.json()
                except (aiohttp.ClientError,TimeoutError):return None
            async def wait(predicate,label,limit=25):
                end=time.monotonic()+limit
                while time.monotonic()<end:
                    states={i:await status(i) for i,p in processes.items() if p.poll() is None}
                    if predicate(states):return states
                    await asyncio.sleep(.2)
                raise AssertionError(f'Timeout: {label}; states={states}')
            def converged(ss,leader,members,index=None):
                return all(ss.get(i) and ss[i]['leader_id']==leader and ss[i]['voters']==sorted(members) and (index is None or ss[i]['commit_index']==index) for i in members) and ss[leader]['ready']
            async def write(i,op):
                async with session.ws_connect(f'http://127.0.0.1:{ports[i][0]}/ws') as ws:
                    await ws.send_json(op)
                    async with asyncio.timeout(10):
                        async for msg in ws:
                            data=json.loads(msg.data)
                            if data.get('type')=='ack':return data
            def clear(name):return dict(op_id=name,kind='CLEAR',data={'user':'test'})
            try:
                start(1)
                await wait(lambda ss:converged(ss,1,[1]),'single server bootstrap')
                assert (await write(1,clear('solo')))['ok']
                start(2)
                await wait(lambda ss:converged(ss,2,[1,2],1),'higher ID takes over')
                assert (await write(1,clear('forward')))['ok']
                kill(2)
                await wait(lambda ss:converged(ss,1,[1],2),'leader failure')
                assert (await write(1,clear('survivor')))['ok']
                start(2)
                await wait(lambda ss:converged(ss,2,[1,2],3),'higher ID returns')
                for i in (7,12,25):
                    start(i)
                    members=[j for j in ids if j<=i]
                    await wait(lambda ss:converged(ss,i,members,3),f'node {i} joins')
                print('PASS classical Bully startup, joins, failover and restart',flush=True)
                ops=[dict(op_id=f'concurrent-{i}',kind='STROKE' if i%2 else 'CLEAR',data=({'user':'test','color':'#123456','width':3,'points':[[.1,.2],[.5,.6]]} if i%2 else {'user':'test'})) for i in range(8)]
                ops[3] = dict(op_id='erase', kind='ERASE', data={'user':'test','width':12,'points':[[.1,.2],[.5,.6]]})
                results=await asyncio.gather(*(write(ids[i%len(ids)],op) for i,op in enumerate(ops)))
                assert all(r['ok'] for r in results),results
                await wait(lambda ss:converged(ss,25,ids,11) and len({s['board_hash'] for s in ss.values()})==1,'five-voter ordered convergence')
                assert (await write(25,ops[0]))['duplicate']
                print('PASS: arbitrary IDs join as voters; five-node stable leadership, concurrent drawing/clear and deduplication',flush=True)
                kill(25)
                await wait(lambda ss:converged(ss,12,[1,2,7,12],11),'highest-ID election only after leader failure')
                assert (await write(1,clear('second-failover')))['ok']
                start(25)
                await wait(lambda ss:converged(ss,25,ids,12),'restart catches up and takes over')
                print('PASS: leader 25 crash -> 12 elected; 25 returns',flush=True)
            except BaseException:
                for i,log in logs.items():
                    if not log.closed:log.flush()
                    print(f'--- node {i} log ---\n'+(Path(tmp)/f'{i}.log').read_text()[-6000:])
                raise
            finally:
                for i,p in processes.items():
                    if p.poll() is None:kill(i)

if __name__=='__main__':asyncio.run(scenario())
