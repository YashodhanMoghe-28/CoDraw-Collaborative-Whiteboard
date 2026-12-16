# Course-aligned CoDraw

## Architecture
Browser clients connect to any server via WebSocket. Followers forward drawing
requests to the elected leader over TCP. Every server runs UDP multicast discovery
and saves an independent local operation history.

```mermaid
flowchart TD
 C[Browser clients] -->|WebSocket| L[Leader / sequencer]
 C -->|WebSocket| F[Followers]
 F -->|Forward requests and ACKs| L
 L -->|Ordered replication and commit| F
 L --> S[Local log]
 F --> T[Local logs]
 D[UDP multicast discovery] --- L
 D --- F
```

## Lecture mapping

- 03 Client-server: replicated servers, browser clients.
- 04 Dynamic discovery: periodic multicast announcements, peer table.
- 10 Multicast: a single sequencer assigns increasing sequence numbers to STROKE, ERASE
  and CLEAR. ERASE removes ink along a path with the selected width. Application-level multicast uses TCP fan-out.
- 12 Elections: classical Bully. A higher-ID server can trigger an election while a lower-ID
  leader is healthy. The highest reachable ID wins after recovery.
- 13 Replication: primary-backup, unique request IDs, all current replicas acknowledge.
- 14 Fault tolerance: heartbeat timeouts, election, durable logs and recovery.

## Message flow
HELLO discovers addresses. ELECTION asks higher IDs, OK means a higher process will compete or already leads. COORDINATOR announces the winner after recovery. HISTORY requests saved logs before takeover. REPLICATE sends the
complete ordered log and receives a durable ACK. COMMIT marks the confirmed prefix.
HEARTBEAT repeats the leader identity and commit position. FORWARD relays client requests.

No PREPARE/ACCEPT or majority quorum protocol. Epoch is only a leadership generation
(counter and leader ID) to reject delayed old messages. Commit index is the number
of confirmed operations. Full-log transfer avoids gap buffering for this small demo.

## Recovery and membership
A leader holds the write lock, freezes the current synchronized membership,
assigns the next sequence number and waits for every member to persist the log.
It then marks it committed and sends COMMIT. A missing ACK causes a failed/uncertain
request and recovery. Clients retry the same operation ID. A new leader collects
the histories of every reachable server, checks that all histories are prefixes
of the longest history, then replicates the longest history before accepting writes.
An unconfirmed suffix may become confirmed. Conflicting histories stop recovery.

New peers synchronize before joining the replication group. A higher-ID newcomer or returning server triggers an election and recovers
the board before taking over. A lower-ID server joins as a follower. Missing peers expire
after twice the heartbeat timeout (default eight seconds).

## Assumptions
Connected trusted LAN with bounded delays, unique IDs, process crashes and intact
storage. Membership is based on discovery/timeouts, not a view-synchronous group
membership service. Network partitions can create independent leaders and divergent
histories. Do not claim partition safety or formal reliable multicast guarantees.
A single server has no redundant copy. Full histories are capped at 10,000 operations
and approximately 8 MiB. The course's sequencer and primary-backup concepts underlie
the implementation; exact lecture algorithms for view synchrony are not implemented.
