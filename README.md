# CoDraw — course-aligned simplified version

Requires Python 3.11+ and aiohttp. Start one process on each laptop with a unique
positive ID. No fixed server count, IP list or voter configuration is required.

Windows:
```powershell
py -3 -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
.venv\Scripts\python.exe server.py --id 1
```

macOS/Linux:
```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python server.py --id 2
```

For more laptops use unique IDs. Connect to the same private LAN. Open any server's
printed HTTP address from any browser. Clients require no Python. Select Pen or Eraser in the toolbar. The size slider controls both tools. Erasing is replicated and saved like drawing. Classical Bully elects the highest reachable server ID. A higher-ID server
that joins or returns takes over after the election and log recovery. Every synchronized replica must acknowledge a write,
so four active replicas require four ACKs including the leader's local save.
After failure detection, unavailable members expire and survivors recover.

Allow TCP 8000 (HTTP/WebSocket), TCP 9000 (peer requests), UDP 9999 (multicast).
If the advertised address is wrong, use --advertise YOUR_LAN_IP. If multicast is
blocked, use --no-discovery --peers HOST:9000 as a fallback. Use --verbose for
heartbeat logs. GET /status reports membership and committed index.
Local demo: python run_local.py --nodes 4, then open http://127.0.0.1:8001.

Upgrade: stop all servers, replace code everywhere, keep each node's own data
directory if its history belongs to the same board. Old state is migrated on
startup. Do not mix protocol versions or independent divergent boards. For a fresh
demo use a fresh --data-dir on every node. The old persisted schema is migrated.

state.json is authoritative; operations.jsonl is the readable log projection.
Transient Windows file replacement errors are retried. A temporary lock on the
JSONL projection does not invalidate the authoritative state.

## Code guide (read in this order)

- server.py — starts one server and stores its shared state.
- config.py — node ID, ports and timing settings.
- discovery.py — discover nearby servers using UDP multicast.
- membership.py — track live servers and admit synchronized newcomers.
- election.py — check heartbeats and elect a leader only when needed.
- replication.py — order drawing requests and copy them to all replicas.
- peer_handler.py — handle messages from other servers.
- transport.py — send newline-separated JSON over TCP.
- operations.py — check drawing data and compare board histories.
- log_store.py — save and reload the local history.
- web_interface.py — send board state and handle browser WebSockets.
- static/index.html — drawing interface.
- run_local.py — launch multiple servers for testing on one machine.

Node combines small classes in server.py. All their methods use the same Node
instance and shared fields. Each module has one main purpose.

### Multiple servers on Windows

Open separate terminals in the same folder. Use one line per terminal:

```powershell
.venv\Scripts\python.exe server.py --id 1 --http-port 8000 --peer-port 9000
.venv\Scripts\python.exe server.py --id 2 --http-port 8001 --peer-port 9001
.venv\Scripts\python.exe server.py --id 3 --http-port 8002 --peer-port 9002
```

Wait for each node to become leader before starting the next one. Open localhost ports 8000, 8001, 8002 in separate tabs.
Stop node 3 to see node 2 take over after recovery. Restart node 3 to see it reclaim leadership. On a phone use the actual LAN IP.

See DESIGN.md and demo_script.md. Connected-LAN crash/recovery model only;
partition safety and view-synchronous membership are outside scope.

Tests:
```bash
python -m unittest discover -s tests -v
python tests/discovery_smoke.py
python tests/integration.py
node tests/frontend.cjs
```
