"""Deterministic failures at protocol boundaries; no external test dependencies."""
import asyncio
import copy
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from server import Node, digest
from log_store import Store


def op(name):
    return dict(op_id=name, kind='CLEAR', data={'user':'test'})


class ProtocolTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.nodes = {}
        self.down = set()
        self.block = set()
        self.lose_reply = set()
        for i in range(1,4):
            a=SimpleNamespace(id=i,voters=[1,2,3],cluster='test',data_dir=str(Path(self.tmp.name)/str(i)),rpc_timeout=.1,advertise='127.0.0.1',peer_port=9000+i,http_port=8000+i,timeout=.2,heartbeat=.05,peers='',verbose=False)
            self.nodes[i]=Node(a)
        for node in self.nodes.values(): node.set_view([1,2,3])
        for i,node in self.nodes.items():
            for j,peer in self.nodes.items():
                if i!=j: node.learn(peer.info())
            async def rpc(j,kind,_node=node,**kwargs):
                if j in self.down or (_node.a.id,j) in self.block:
                    return None
                result=await self.nodes[j].handle(copy.deepcopy(_node.envelope(kind,**kwargs)))
                if (_node.a.id,j,kind) in self.lose_reply:
                    return None
                # Mirror production fencing on a higher response ballot.
                if result.get('epoch',[0,0]) > _node.s['epoch']:
                    _node.s['epoch']=result['epoch'];_node.ready=False;_node.role='FOLLOWER';_node.leader=None;_node.persist()
                return copy.deepcopy(result)
            node.rpc=rpc
        await self.nodes[3].elect()
        self.assertTrue(self.nodes[3].ready)

    async def asyncTearDown(self):
        for n in self.nodes.values():
            for task in list(n.tasks): task.cancel()
            await asyncio.gather(*n.tasks,return_exceptions=True)
            n.store.close()
        self.tmp.cleanup()

    async def test_forward_concurrent_order_and_dedup(self):
        results=await asyncio.gather(*(self.nodes[1].submit(op(str(i))) for i in range(10)))
        self.assertTrue(all(r['ok'] for r in results))
        self.assertEqual(sorted(r['seq'] for r in results), list(range(1,11)))
        repeat=await self.nodes[2].submit(op('0'))
        self.assertTrue(repeat['duplicate'])
        self.assertEqual(len({digest(n.s['history']) for n in self.nodes.values()}),1)

    async def test_crash_before_commit_notification_preserves_history(self):
        leader=self.nodes[3]; ballot=leader.s['epoch'][:]
        entry=dict(**op('uncertain'),seq=1,epoch=ballot)
        # Leader and voter 1 save a pending operation. Client success has not been sent;
        # no follower has learned a commit index yet.
        for i in (1,3):
            r=await self.nodes[i].handle(leader.envelope('REPLICATE',ballot=ballot,history=[entry]))
            self.assertTrue(r['ok'])
        self.down.add(3)
        self.nodes[2].peers.pop(3); self.nodes[1].peers.pop(3)
        for n in self.nodes.values(): n.last_heartbeat=0
        await self.nodes[2].elect()
        self.assertTrue(self.nodes[2].ready)
        self.assertEqual(self.nodes[2].s['commit_index'],1)
        self.assertEqual(self.nodes[2].s['history'][0]['op_id'],'uncertain')
        self.assertTrue((await self.nodes[2].submit(op('uncertain')))['duplicate'])

    async def test_missing_acks_cannot_commit_in_current_view(self):
        self.down.update((1,2))
        r=await self.nodes[3].submit(op('blocked'))
        self.assertFalse(r['ok'])
        self.assertEqual(self.nodes[3].s['commit_index'],0)

    async def test_stale_leader_fenced(self):
        old=self.nodes[3].s['epoch'][:]
        self.down.add(3);self.nodes[2].peers.pop(3); self.nodes[1].peers.pop(3)
        for n in self.nodes.values(): n.last_heartbeat=0
        await self.nodes[2].elect()
        entry=dict(**op('stale'),seq=1,epoch=old)
        r=await self.nodes[1].handle(self.nodes[3].envelope('REPLICATE',ballot=old,history=[entry]))
        self.assertFalse(r['ok'])
        self.assertTrue((await self.nodes[2].submit(op('current')))['ok'])

    async def test_lost_replication_ack_recovers_without_duplicate(self):
        self.lose_reply={(3,1,'REPLICATE'),(3,2,'REPLICATE')}
        self.assertFalse((await self.nodes[3].submit(op('lost')))['ok'])
        self.lose_reply.clear()
        await self.nodes[3].elect()
        self.assertTrue((await self.nodes[3].submit(op('lost')))['duplicate'])
        self.assertEqual(len(self.nodes[3].s['history']),1)

    async def test_storage_restart_and_identity_guard(self):
        await self.nodes[3].submit(op('persisted'))
        node=self.nodes[1];node.store.close()
        restored=Store(node.a.data_dir,1,'test')
        self.assertEqual(restored.state['commit_index'],1)
        restored.close()
        with self.assertRaises(RuntimeError):
            Store(node.a.data_dir,2,'test')

    async def test_follower_rumour_does_not_refresh_heartbeat(self):
        follower = self.nodes[1]
        follower.last_heartbeat = 0
        follower.observe_leader(self.nodes[2].status())
        self.assertEqual(follower.last_heartbeat, 0)

    async def test_conflicting_committed_prefix_rejected(self):
        await self.nodes[3].submit(op('committed'))
        r=await self.nodes[1].handle(self.nodes[3].envelope('REPLICATE',ballot=[99,3],history=[]))
        self.assertFalse(r['ok'])

if __name__=='__main__':
    unittest.main(verbosity=2)
