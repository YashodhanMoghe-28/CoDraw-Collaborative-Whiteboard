"""Messages exchanged between servers.

These methods share the Node state in server.py. They are grouped here
so each file has one main job.
"""
import asyncio
import json
import random
import time
from operations import digest


class PeerHandler:
    async def rpc(self, i, kind, **kwargs):
        """Send one message to a peer and read its reply."""
        if i == self.a.id:
            return await self.handle(self.envelope(kind, **kwargs))
        p = self.peers.get(i)
        if not p:
            return None
        r = await self.transport.call((p['host'], p['peer_port']), self.envelope(kind, **kwargs))
        if r:
            self.learn(p)
            for item in r.get('nodes', []):
                # Gossip gives addresses, not evidence of liveness.
                if item['id'] not in self.peers:
                    self.learn(item)
            if r.get('epoch', [0, 0]) > self.s['epoch']:
                self.s['epoch'] = r['epoch']
                self.ready = False
                self.role = 'FOLLOWER'
                self.leader = None
                self.persist()
        return r

    async def handle(self, m):
        """Read a message from another server and perform the requested action."""
        if self.fatal:
            return {'ok': False, 'error': 'Storage failure'}
        if m.get('cluster') != self.a.cluster or m.get('protocol') != 6:
            return {'ok': False, 'error': 'Cluster/protocol mismatch; update every server to this version'}
        sender = int(m['node']['id'])
        self.learn(m['node'])
        kind = m['type']
        base = dict(ok=True, epoch=self.s['epoch'])
        # HELLO shares server addresses and current leadership.
        if kind == 'HELLO':
            return dict(base, nodes=[self.info(), *[dict(id=p['id'], host=p['host'], peer_port=p['peer_port'], http_port=p['http_port']) for p in self.live().values()]], status=self.status())
        if kind == 'ELECTION':
            if self.a.id > sender:
                if not (self.role == 'LEADER' and self.ready and not any(i > self.a.id for i in self.live())):
                    self.spawn(self.elect())
                return dict(base, type='OK')
            return dict(base, ok=False)
        if kind == 'FORWARD':
            if self.role != 'LEADER':
                return dict(ok=False, error='Election in progress')
            return await self.submit(m['operation'])
        # A candidate requests history before it becomes leader.
        if kind == 'HISTORY':
            return dict(base, history=self.s['history'], commit_index=self.s['commit_index'])
        ballot = m.get('ballot', [0, 0])
        if ballot < self.s['epoch'] or ballot[1] != sender:
            return dict(base, ok=False, error='Old leadership generation')
        # Store the same ordered log before sending a successful reply.
        if kind == 'REPLICATE':
            history = m['history']
            old = self.s['history']
            if any(op.get('seq') != n for n, op in enumerate(history, 1)):
                return dict(base, ok=False, error='Sequence gap')
            if history[:len(old)] != old:
                return dict(base, ok=False, error='History conflict or outdated replica')
            self.s.update(epoch=ballot, history=history)
            self.leader = sender
            self.last_heartbeat = time.monotonic()
            if sender != self.a.id:
                self.ready = False
                self.role = 'FOLLOWER'
            self.persist()
            self.log('REPLICATE', f'saved sequence={len(history)}')
            return dict(ok=True, epoch=ballot, seq=len(history))
        # COMMIT and heartbeats communicate the confirmed position.
        if kind in ('COMMIT', 'HEARTBEAT', 'COORDINATOR'):
            if kind in ('HEARTBEAT', 'COORDINATOR') and sender != self.a.id:
                self.set_view(m['voters'])
            if ballot > self.s['epoch']:
                self.s['epoch'] = ballot
                self.ready = False
                self.persist()
            self.leader = sender
            self.last_heartbeat = time.monotonic()
            if sender != self.a.id:
                self.role = 'FOLLOWER' if self.a.id in m['voters'] else 'RECOVERING'
            c = m.get('commit_index', 0)
            if c > self.s['commit_index'] and c <= len(self.s['history']) and digest(self.s['history'][:c]) == m.get('hash'):
                self.s['commit_index'] = c
                self.persist()
                self.log('COMMIT', f'index={c} leader={sender}')
                await self.publish()
            if kind == 'HEARTBEAT' and self.a.verbose:
                self.log('HEARTBEAT', f'leader={sender} commit={c}')
            return dict(ok=True, epoch=self.s['epoch'], seq=len(self.s['history']), commit_index=self.s['commit_index'], hash=digest(self.s['history']))
        return dict(base, ok=False, error='Unknown message')

    async def peer_connection(self, reader, writer):
        """Read JSON messages from a server connection until it closes."""
        try:
            while not self.stopping.is_set():
                line = await asyncio.wait_for(reader.readline(), self.a.timeout * 4)
                if not line:
                    break
                try:
                    m = json.loads(line)
                    result = await self.handle(m)
                except (ValueError, KeyError, TypeError) as exc:
                    result = dict(ok=False, error=str(exc))
                if random.random() < self.a.drop_rate:
                    break  # response lost AFTER processing: retry/idempotency test
                writer.write(json.dumps(result, separators=(',', ':')).encode()+b'\n')
                await writer.drain()
        except (OSError, TimeoutError, ValueError):
            pass
        finally:
            writer.close()
