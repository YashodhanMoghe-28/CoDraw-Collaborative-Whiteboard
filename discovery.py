"""LAN UDP multicast advertisements. No voting-set changes occur here."""
import asyncio
import json
import socket


class Discovery(asyncio.DatagramProtocol):
    def __init__(self, node):
        """Keep a reference to the server that owns this socket."""
        self.node = node
        self.transport = None

    def connection_made(self, transport):
        """Remember the UDP socket once it opens."""
        self.transport = transport

    def datagram_received(self, data, address):
        """Read nearby server announcements from the same cluster."""
        try:
            hello = json.loads(data)
            if hello.get('cluster') == self.node.a.cluster and hello.get('protocol') == 6:
                self.node.learn(hello['node'])
        except (ValueError, KeyError, TypeError):
            pass

    async def start(self):
        """Listen on a multicast address shared by all servers."""
        a = self.node.a
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(('', a.discovery_port))
            group = socket.inet_aton(a.multicast_group)
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, group + socket.inet_aton(a.multicast_interface or a.advertise))
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(a.multicast_interface or a.advertise))
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
            sock.setblocking(False)
            await asyncio.get_running_loop().create_datagram_endpoint(lambda: self, sock=sock)
        except BaseException:
            sock.close()
            raise

    def announce(self):
        """Broadcast our ID, address and ports to the multicast group."""
        self.transport.sendto(json.dumps(self.node.envelope('HELLO')).encode(),
                              (self.node.a.multicast_group, self.node.a.discovery_port))

    def close(self):
        """Close the discovery socket when the application stops."""
        if self.transport:
            self.transport.close()
