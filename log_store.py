"""Atomic durable state plus a human-readable JSONL operation-log projection.

state.json is authoritative: leadership epoch, operation history and commit index change
atomically. operations.jsonl is rebuilt from it after a crash, never the reverse.
Full-history rewriting is intentionally simple and suitable for classroom demos.
"""
import json
import os
import time
import logging
from pathlib import Path


class Store:
    def __init__(self, path, node_id, cluster):
        """Load this server’s saved board and prevent two processes sharing its directory."""
        self.path = Path(path)
        self.path.mkdir(parents=True, exist_ok=True)
        self.lockfile = open(self.path / 'node.lock', 'a+b')
        self.lockfile.seek(0)
        self.lockfile.write(b'0')
        self.lockfile.flush()
        self.lockfile.seek(0)
        try:
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(self.lockfile.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.lockfile, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            self.lockfile.close()
            raise RuntimeError('Data directory is already used by another process') from exc
        self.identity = dict(node_id=node_id, cluster=cluster)
        f = self.path / 'state.json'
        self.state = json.loads(f.read_text()) if f.exists() else dict(
            **self.identity, voters=[node_id], epoch=[0, 0], history=[], commit_index=0)
        # Convert older saved files to the current format without losing strokes.
        self.state.setdefault('epoch', self.state.pop('promise', [0, 0]))
        self.state.pop('accepted', None)
        if any(self.state[k] != v for k, v in self.identity.items()):
            self.lockfile.close()
            raise RuntimeError('Stored node ID or cluster differs.')
        self.save()

    def atomic(self, name, data):
        """Write to a temporary file, then replace the old file safely."""
        tmp = self.path / (name + '.tmp')
        with open(tmp, 'w', encoding='utf-8') as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        # Windows can briefly lock a file. Retry before giving up.
        for attempt in range(6):
            try:
                os.replace(tmp, self.path / name)
                break
            except PermissionError:
                if attempt == 5:
                    raise
                time.sleep(0.05 * (attempt + 1))
        if os.name != 'nt':
            fd = os.open(self.path, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)

    def save(self):
        """Save the real state first, then the readable JSONL copy."""
        self.atomic('state.json', json.dumps(self.state, separators=(',', ':')))
        try:
            self.atomic('operations.jsonl', ''.join(json.dumps(op) + '\n' for op in self.state['history']))
        except PermissionError:
            logging.warning('Readable JSONL copy temporarily locked; state.json saved')

    def close(self):
        """Release the directory lock."""
        self.lockfile.close()
