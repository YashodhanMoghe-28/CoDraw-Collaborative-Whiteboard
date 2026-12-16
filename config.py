"""Configuration: discovery and voting membership are dynamic on a connected classroom LAN."""
import argparse
import socket


def parse_args():
    """Read settings from the command line."""
    p = argparse.ArgumentParser(description='CoDraw distributed whiteboard')
    # Every server needs a different ID. The ports can be reused on different PCs.
    p.add_argument('--id', type=int, required=True)
    p.add_argument('--cluster', default='codraw-class')
    p.add_argument('--host', default='0.0.0.0')
    p.add_argument('--advertise', help='LAN IPv4 override (use for multiple adapters)')
    p.add_argument('--http-port', type=int, default=8000)
    p.add_argument('--peer-port', type=int, default=9000)
    p.add_argument('--discovery-port', type=int, default=9999)
    p.add_argument('--multicast-group', default='239.255.42.99')
    p.add_argument('--multicast-interface', help='IPv4 interface for multicast; defaults to advertised address')
    p.add_argument('--no-discovery', action='store_true')
    p.add_argument('--peers', default='', help='Seed peer addresses host:peer_port,host:peer_port')
    p.add_argument('--data-dir', help='Exclusive per-node persistent directory')
    p.add_argument('--heartbeat', type=float, default=1)
    p.add_argument('--timeout', type=float, default=4)
    p.add_argument('--rpc-timeout', type=float, default=2)
    p.add_argument('--verbose', action='store_true')
    p.add_argument('--drop-rate', type=float, default=0, help='Demo: probability of dropping a peer reply after processing')
    a = p.parse_args()
    if a.id < 1:
        p.error('Node ID must be positive')
    if not 0 <= a.drop_rate <= 1 or a.heartbeat <= 0 or a.timeout <= a.heartbeat or a.rpc_timeout <= 0:
        p.error('Invalid timing or drop-rate parameters')
    a.data_dir = a.data_dir or f'data/node-{a.id}'
    # Find the local network address without sending any data.
    if not a.advertise:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(('192.0.2.1', 9))
            a.advertise = s.getsockname()[0]
        except OSError:
            a.advertise = '127.0.0.1'
        finally:
            s.close()
    return a
