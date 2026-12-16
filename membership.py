"""Find servers and manage the group.

These methods share the Node state in server.py. They are grouped here
so each file has one main job.
"""
import asyncio
import time


class Membership:
    @property
    def quorum(self):
        """Number of saves required. Every server in the current group must save."""
        return len(self.a.voters)

    def set_view(self, voters):
        """Save the current list of synchronized servers."""
        voters = sorted(set(voters))
        if voters and voters != self.a.voters:
            self.a.voters = voters
            self.s['voters'] = voters
            self.persist()
            self.log('MEMBERSHIP', f'voters={voters} required_acks={self.quorum}')

    def learn(self, info):
        """Remember a peer address and the time we last heard from it."""
        i = int(info['id'])
        if i == self.a.id:
            return
        if not isinstance(info['host'], str) or not all(isinstance(info[k], int) and 0 < info[k] < 65536 for k in ('peer_port', 'http_port')):
            return
        old = self.peers.get(i)
        if old is None or time.monotonic() - old['seen'] > self.a.timeout * 2:
            self.log('JOIN', f'peer={i} address={info["host"]}:{info["peer_port"]}')
        self.peers[i] = dict(info, seen=time.monotonic())

    def live(self):
        """Return peers that have not timed out yet."""
        return {i: p for i, p in self.peers.items() if time.monotonic() - p['seen'] < self.a.timeout * 2}

    async def maintain_membership(self):
        """Remove expired peers and synchronize new ones before admitting them."""
        async with self.order_lock:
            if self.role != 'LEADER' or not self.ready:
                return
            live = self.live()
            # Pause writes while a higher-ID server starts its election.
            if any(i > self.a.id for i in live):
                self.ready = False
                self.last_heartbeat = 0
                return
            current = [self.a.id] + [i for i in self.a.voters if i in live]
            self.set_view(current)
            for i in sorted(live):
                if i not in self.a.voters:
                    if await self.sync_peer(i, self.s['epoch'][:], self.s['history']):
                        if self.role != 'LEADER' or not self.ready:
                            return
                        self.set_view(self.a.voters + [i])
                        self.log('JOIN', f'peer={i} synchronized and admitted as voter')
            # Publish the finalized view before accepting the next browser write.
            await self.heartbeat()

    async def tick(self):
        """Repeat discovery, heartbeat checks and elections while running."""
        await asyncio.sleep(1)
        while not self.stopping.is_set():
            try:
                if self.discovery:
                    self.discovery.announce()
                addresses = set(self.seeds + [(p['host'], p['peer_port']) for p in self.peers.values()])
                replies = await asyncio.gather(*(self.transport.call(addr, self.envelope('HELLO')) for addr in addresses))
                for r in replies:
                    if r and r.get('ok'):
                        nodes = r.get('nodes', [])
                        for n, item in enumerate(nodes):
                            if n == 0 or item['id'] not in self.peers:
                                self.learn(item)
                        self.observe_leader(r.get('status'))
                for i, p in self.peers.items():
                    if time.monotonic()-p['seen'] >= self.a.timeout * 2 and not p.get('left'):
                        p['left'] = True
                        self.log('LEAVE', f'peer={i}')
                if self.role == 'LEADER' and self.ready:
                    await self.maintain_membership()
                if time.monotonic() - self.started > self.a.timeout and (
                    not self.healthy_leader() or self.leader < self.a.id
                ):
                    self.spawn(self.elect())
                await self.publish()
            except (OSError, ValueError, KeyError) as exc:
                self.log('FAILURE', str(exc))
            await asyncio.sleep(self.a.heartbeat)
