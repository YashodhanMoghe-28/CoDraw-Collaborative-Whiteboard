# Live demonstration

1. Start node 1 and draw a stroke after it becomes leader.
2. Start node 2 and wait for it to recover the drawing and become leader.
3. Start node 3. It takes over from node 2 after recovering the log.
4. Draw or erase through node 1. It forwards the request to node 3.
5. Stop node 3. After the timeout, node 2 takes over. Verify the drawing is saved.
6. Restart node 3 and verify it becomes leader again. Restarting a lower-ID
   server while node 3 is healthy leaves that server as a follower.

This demo assumes a connected LAN with process crashes and bounded delays.
