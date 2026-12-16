"""Leader election and heartbeat checks.

These methods share the Node state in server.py. They are grouped here
so each file has one main job.
"""
import asyncio
import time
from operations import digest


class Election:
    def healthy_leader(self):
        """Return true if we heard from the leader recently."""
        return self.leader is not None and time.monotonic() - self.last_heartbeat < self.a.timeout

    def observe_leader(self, status):
        """Learn about a leader from its own reply to a discovery request."""
        if status and status.get('role') == 'LEADER' and status.get('ready'):
            leader = status['node_id']
            if leader != self.a.id and status['epoch'] >= self.s['epoch']:
                self.s['epoch'] = status['epoch']
                self.leader = leader
                self.ready = False
                self.role = 'FOLLOWER' if self.a.id in status['voters'] else 'RECOVERING'
                self.last_heartbeat = time.monotonic()
                self.set_view(status['voters'])
                self.persist()

    async def elect(self):
        """Run Bully after a failure or when a lower ID is leader."""
        if self.election_lock.locked() or self.fatal or time.monotonic() < self.election_wait_until:
            return
        async with self.election_lock, self.order_lock:
            # A heartbeat may have arrived while we waited for the lock.
            if self.healthy_leader() and self.leader >= self.a.id:
                return
            self.ready = False
            self.role = 'CANDIDATE'
            self.leader = None
            # Bully asks servers with IDs greater than ours.
            higher = [i for i in self.live() if i > self.a.id]
            self.log('ELECTION', f'contacting higher IDs={higher}')
            answers = await asyncio.gather(*(self.rpc(i, 'ELECTION') for i in higher))
            # A higher ID answered, so wait for it to announce the coordinator.
            if any(r and r.get('type') == 'OK' for r in answers):
                self.election_wait_until = time.monotonic() + self.a.timeout
                return
            # No higher server answered. Recover all reachable logs before taking over.
            members = [self.a.id] + list(self.live())
            replies = await asyncio.gather(*(self.rpc(i, 'HISTORY') for i in members))
            if any(not r or not r.get('ok') for r in replies):
                return
            # All copies must agree on their common prefix; do not merge conflicting boards.
            histories = [r['history'] for r in replies]
            history = max(histories, key=len)
            if any(history[:len(h)] != h for h in histories):
                self.log('RECOVERY', 'Conflicting histories; cannot safely merge')
                return
            # A pending suffix can become committed during recovery.
            # A new generation helps reject delayed messages from a former leader.
            generation = max(r['epoch'][0] for r in replies) + 1
            ballot = [generation, self.a.id]
            self.set_view(members)
            self.s['epoch'] = ballot
            self.persist()
            if not await self.replicate_history(history, ballot):
                return
            self.leader = self.a.id
            self.role = 'LEADER'
            self.ready = True
            self.last_heartbeat = time.monotonic()
            self.log('COORDINATOR', f'leader={self.a.id} recovered={len(history)}')
            await self.heartbeat(kind="COORDINATOR")

    async def heartbeat(self, kind="HEARTBEAT"):
        """Tell peers that the leader is alive and help them catch up."""
        ballot = self.s['epoch'][:]
        c = self.s['commit_index']
        ids = list(self.live())
        replies = await asyncio.gather(*(self.rpc(i, kind, ballot=ballot, commit_index=c, hash=digest(self.s['history'][:c])) for i in ids))
        if self.s['epoch'] != ballot:
            return
        self.last_heartbeat = time.monotonic()
        for i, r in zip(ids, replies):
            if r and r.get('ok') and (r.get('hash') != digest(self.s['history']) or r.get('commit_index') != c):
                self.log('SYNC', f'catching up peer={i}')
                await self.sync_peer(i, ballot, self.s['history'])
