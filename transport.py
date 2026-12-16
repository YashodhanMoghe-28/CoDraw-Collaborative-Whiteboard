"""Persistent, serialized TCP RPC channels; newline JSON framing, bounded reads."""
import asyncio
import json

MAX_BYTES = 16 * 1024 * 1024


class Transport:
    def __init__(self, timeout):
        """Keep connections so we do not reconnect for every message."""
        self.timeout = timeout
        self.channels = {}
        self.locks = {}

    async def call(self, address, message):
        """Send one JSON request and wait for its reply."""
        key = tuple(address)
        # Only one request at a time on each connection keeps replies in order.
        async with self.locks.setdefault(key, asyncio.Lock()):
            try:
                async with asyncio.timeout(self.timeout):
                    if key not in self.channels:
                        self.channels[key] = await asyncio.open_connection(*key, limit=MAX_BYTES)
                    reader, writer = self.channels[key]
                    # A newline tells the receiver where one message ends.
                    data = json.dumps(message, separators=(',', ':')).encode() + b'\n'
                    if len(data) > MAX_BYTES:
                        raise ValueError('Demo history size limit reached')
                    writer.write(data)
                    await writer.drain()
                    line = await reader.readline()
                    if not line:
                        raise ConnectionError('Peer disconnected')
                    return json.loads(line)
            # A broken connection is closed and reopened on the next request.
            except (OSError, TimeoutError, ValueError):
                pair = self.channels.pop(key, None)
                if pair:
                    pair[1].close()
                return None

    async def close(self):
        """Close every open TCP connection."""
        for _, writer in self.channels.values():
            writer.close()
        self.channels.clear()
