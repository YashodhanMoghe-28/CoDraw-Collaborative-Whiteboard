"""Ordered drawing changes and copying the log.

These methods share the Node state in server.py. They are grouped here
so each file has one main job.
"""
import asyncio
import json
from operations import digest, validate_operation
from transport import MAX_BYTES


class Replication:
    async def replicate_history(self, history, ballot):
        """Save the log on all current replicas before confirming a change."""
        # Primary-backup: every member of the current view must save the log.
        members = self.a.voters[:]
        replies = await asyncio.gather(*(self.rpc(i, 'REPLICATE', ballot=ballot, history=history) for i in members))
        if any(not r or not r.get('ok') for r in replies) or self.s['epoch'] != ballot:
            self.ready = False
            self.last_heartbeat = 0
            self.log('RECOVERY', 'Waiting for all current replicas')
            return False
        # All replicas saved the change; now mark it confirmed.
        self.s['commit_index'] = len(history)
        self.persist()
        await asyncio.gather(*(self.rpc(i, 'COMMIT', ballot=ballot, commit_index=len(history), hash=digest(history)) for i in members if i != self.a.id))
        self.log('COMMIT', f'index={len(history)} acknowledgements={members}')
        await self.publish()
        return self.s['epoch'] == ballot

    async def sync_peer(self, i, ballot, history):
        """Copy the saved history and confirmed index to one peer."""
        r = await self.rpc(i, 'REPLICATE', ballot=ballot, history=history)
        if r and r.get('ok'):
            r = await self.rpc(i, 'COMMIT', ballot=ballot, commit_index=self.s['commit_index'], hash=digest(history[:self.s['commit_index']]))
            return bool(r and r.get('ok'))
        return False

    async def submit(self, raw):
        """Validate a drawing request, forward it or assign its sequence number."""
        try:
            op = validate_operation(raw)
        except (ValueError, TypeError) as exc:
            return dict(ok=False, error=str(exc), permanent=True)
        if self.leader != self.a.id:
            if self.leader is not None:
                r = await self.rpc(self.leader, 'FORWARD', operation=op)
                return r or dict(ok=False, error='Leader unavailable; retrying')
            return dict(ok=False, error='Election in progress')
        async with self.order_lock:
            if self.role != 'LEADER' or not self.ready:
                return dict(ok=False, error='Waiting for replication or election')
            # The browser retries with the same ID, so do not draw twice.
            for old in self.s['history']:
                if old['op_id'] == op['op_id']:
                    if any(old[k] != op[k] for k in ('kind', 'data')):
                        return dict(ok=False, permanent=True, error='Operation ID reused with different data')
                    if old['seq'] <= self.s['commit_index']:
                        return dict(ok=True, seq=old['seq'], duplicate=True)
                    return dict(ok=False, error='Previous attempt awaiting recovery')
            if len(self.s['history']) >= 10000:
                return dict(ok=False, permanent=True, error='Demo limit: 10000 operations')
            ballot = self.s['epoch'][:]
            # Only the leader chooses the next sequence number.
            op.update(seq=len(self.s['history']) + 1, epoch=ballot)
            history = self.s['history'] + [op]
            if len(json.dumps(history).encode()) > MAX_BYTES // 2:
                return dict(ok=False, permanent=True, error='Demo history size limit reached')
            if await self.replicate_history(history, ballot):
                return dict(ok=True, seq=op['seq'])
            return dict(ok=False, error='Commit not confirmed; retry same ID')
