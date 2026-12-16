"""Start CoDraw and hold shared state used by the small server modules."""
import asyncio
import logging
import signal
import time
from pathlib import Path
from aiohttp import web
from config import parse_args
from discovery import Discovery
from log_store import Store
from transport import Transport, MAX_BYTES
from operations import digest, validate_operation
from election import Election
from replication import Replication
from membership import Membership
from peer_handler import PeerHandler
from web_interface import WebInterface

LOG = logging.getLogger('codraw')


# Each base class supplies related methods. Node holds their shared data.
class Node(Election, Replication, Membership, PeerHandler, WebInterface):
    def __init__(self, a):
        """Set up the server, load saved drawings, and create shared locks."""
        self.a = a
        self.store = Store(a.data_dir, a.id, a.cluster)
        self.s = self.store.state
        self.transport = Transport(a.rpc_timeout)
        self.peers = {}
        self.role = 'RECOVERING'
        self.leader = None
        self.ready = False
        self.last_heartbeat = 0
        self.started = time.monotonic()
        self.a.voters = self.s.get('voters', [a.id])[:]
        self.last_heartbeat = self.started
        # Only one change may be ordered at a time; elections also use this lock.
        self.order_lock = asyncio.Lock()
        self.election_lock = asyncio.Lock()
        self.election_wait_until = 0
        # Open browser connections and background jobs.
        self.clients = set()
        self.tasks = set()
        self.discovery = None
        self.stopping = asyncio.Event()
        self.fatal = False
        self.seeds = [tuple(x.rsplit(':', 1)) for x in a.peers.split(',') if x]
        self.seeds = [(h, int(p)) for h, p in self.seeds]

    def log(self, tag, text):
        """Print a short message with this server ID."""
        LOG.info('[%s] node=%s %s', tag, self.a.id, text)

    def spawn(self, coroutine):
        """Start a background job and stop safely if that job crashes."""
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)
        def finished(done):
            self.tasks.discard(done)
            if not done.cancelled() and done.exception() is not None:
                self.log('FAILURE', f'Background task stopped: {done.exception()}')
                self.ready = False
                self.stopping.set()
        task.add_done_callback(finished)
        return task

    def persist(self):
        """Save the board and server information to disk."""
        try:
            self.store.save()
        except OSError:
            self.fatal = True
            self.ready = False
            self.stopping.set()
            raise

    def info(self):
        """Return this server address so other devices can find it."""
        return dict(id=self.a.id, host=self.a.advertise, peer_port=self.a.peer_port, http_port=self.a.http_port)

    def envelope(self, kind, **kwargs):
        """Add the sender identity and cluster name to every peer message."""
        return dict(type=kind, cluster=self.a.cluster, protocol=6, voters=self.a.voters[:], node=self.info(), **kwargs)

    def status(self):
        """Build the status shown in the browser and by other servers."""
        peers = self.live()
        return dict(node_id=self.a.id, role=self.role, leader_id=self.leader,
                    epoch=self.s['epoch'], ready=self.ready, voters=self.a.voters,
                    quorum=self.quorum, peers=sorted(peers), last_seq=len(self.s['history']),
                    commit_index=self.s['commit_index'], uptime=int(time.monotonic()-self.started),
                    endpoints=[f'http://{p["host"]}:{p["http_port"]}' for p in [self.info(), *peers.values()]],
                    board_hash=digest(self.s['history'][:self.s['commit_index']]))

    async def start(self):
        """Open the network endpoints, run the server, and close resources on exit."""
        # TCP connects servers; HTTP and WebSocket connect browsers.
        peer_server = await asyncio.start_server(self.peer_connection, self.a.host, self.a.peer_port, limit=MAX_BYTES)
        app = web.Application()
        async def index(_):
            return web.FileResponse(Path(__file__).parent / 'static' / 'index.html')
        async def status(_):
            return web.json_response(self.status())
        app.router.add_get('/', index)
        app.router.add_get('/status', status)
        app.router.add_get('/ws', self.websocket)
        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, self.a.host, self.a.http_port).start()
        if not self.a.no_discovery:
            self.discovery = Discovery(self)
            try:
                await self.discovery.start()
            except OSError as exc:
                self.log('FAILURE', f'Multicast unavailable: {exc}. Use --peers seed fallback.')
                self.discovery = None
        self.log('JOIN', f'Open http://{self.a.advertise}:{self.a.http_port} voters={self.a.voters} required_acks={self.quorum}')
        self.spawn(self.tick())

        # Wait until Ctrl+C or a fatal error requests shutdown.
        try:
            await self.stopping.wait()
        finally:
            if self.discovery:
                self.discovery.close()
            for task in list(self.tasks):
                task.cancel()
            await asyncio.gather(*self.tasks, return_exceptions=True)
            for ws in tuple(self.clients):
                await ws.close()
            peer_server.close()
            await peer_server.wait_closed()
            await self.transport.close()
            await runner.cleanup()
            self.store.close()


async def main():
    """Read command line settings and run one server."""
    a = parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(message)s', datefmt='%H:%M:%S')
    node = Node(a)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, node.stopping.set)
        except NotImplementedError:
            pass
    await node.start()


if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
