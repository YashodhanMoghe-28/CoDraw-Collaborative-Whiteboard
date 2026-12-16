"""Messages exchanged with browser clients.

These methods share the Node state in server.py. They are grouped here
so each file has one main job.
"""
import asyncio
import json
from aiohttp import web, WSMsgType


class WebInterface:
    async def publish(self):
        """Send the confirmed drawing history and status to connected browsers."""
        msg = dict(type='state', status=self.status(), history=self.s['history'][:self.s['commit_index']])
        for ws in tuple(self.clients):
            try:
                await asyncio.wait_for(ws.send_json(msg), 1)
            except (OSError, TimeoutError, RuntimeError):
                self.clients.discard(ws)
                await ws.close()

    async def websocket(self, request):
        """Handle drawing requests from a browser and send acknowledgements."""
        ws = web.WebSocketResponse(heartbeat=10, max_msg_size=512*1024)
        await ws.prepare(request)
        self.clients.add(ws)
        self.log('CLIENT', 'browser connected')
        await ws.send_json(dict(type='state', status=self.status(), history=self.s['history'][:self.s['commit_index']]))
        try:
            async for msg in ws:
                if msg.type == WSMsgType.TEXT:
                    try:
                        op = json.loads(msg.data)
                        result = await self.submit(op)
                        await ws.send_json(dict(type='ack', op_id=op.get('op_id'), **result))
                    except (ValueError, TypeError, AttributeError):
                        await ws.send_json(dict(type='error', error='Malformed request'))
        finally:
            self.clients.discard(ws)
        return ws
