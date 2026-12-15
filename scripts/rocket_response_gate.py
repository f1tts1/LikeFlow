"""Loopback-only RocketMQ remoting proxy for the lost publisher reply test."""
from contextlib import contextmanager
import json
import socket
import socketserver
import struct
import threading


class ResponseGate:
    def __init__(self, port, upstream):
        self.key = None
        self.received = threading.Event()
        self.port = port
        self.upstream = upstream

    @contextmanager
    def run(self):
        gate = self

        class Server(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True

        class Handler(socketserver.BaseRequestHandler):
            def handle(self):
                try:
                    broker = socket.create_connection(("127.0.0.1", gate.upstream))
                except OSError:
                    return
                with self.request, broker:
                    withheld = set()
                    lock = threading.Lock()

                    def forward(source, destination, reply):
                        try:
                            with source.makefile("rb") as wire:
                                while lead := wire.read(4):
                                    if len(lead) != 4:
                                        break
                                    size, = struct.unpack(">I", lead)
                                    frame = wire.read(size)
                                    if len(frame) != size:
                                        break
                                    flags, = struct.unpack(">I", frame[:4])
                                    header = frame[4:4 + (flags & 0xFFFFFF)]
                                    blocked = False
                                    if flags >> 24 == 0:
                                        opaque = json.loads(header)["opaque"]
                                        with lock:
                                            if reply and opaque in withheld:
                                                withheld.remove(opaque)
                                                gate.received.set()
                                                blocked = True
                                            elif not reply and gate.key and gate.key.encode() in frame:
                                                withheld.add(opaque)
                                    if not blocked:
                                        destination.sendall(lead + frame)
                        except (OSError, ValueError, KeyError, struct.error):
                            pass
                        finally:
                            try:
                                destination.shutdown(socket.SHUT_WR)
                            except OSError:
                                pass

                    sender = threading.Thread(target=forward, args=(self.request, broker, False), daemon=True)
                    sender.start()
                    forward(broker, self.request, True)

        with Server(("127.0.0.1", self.port), Handler) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                yield self
            finally:
                server.shutdown()
                thread.join()
