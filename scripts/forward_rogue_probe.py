"""Send a deliberately invalid Secure Forward PING from a disposable container."""

from __future__ import annotations

import hashlib
import socket
import ssl

import msgpack


def read_message(connection: ssl.SSLSocket):
    unpacker = msgpack.Unpacker(raw=False)
    while True:
        try:
            return next(unpacker)
        except StopIteration:
            unpacker.feed(connection.recv(4096))


context = ssl.create_default_context(cafile="/probe/run/receiver-ca.pem")
context.check_hostname = True
with socket.create_connection(("receiver", 24224), timeout=5) as raw:
    with context.wrap_socket(raw, server_hostname="receiver") as connection:
        hello = read_message(connection)
        assert hello[0] == "HELO"
        salt = b"wrong-client-salt"
        wrong_digest = hashlib.sha512(salt + b"rogue.local" + hello[1]["nonce"]
                                      + b"wrong-key").hexdigest()
        connection.sendall(msgpack.packb(["PING", "rogue.local", salt, wrong_digest, "", ""]))
        pong = read_message(connection)
        assert pong[0] == "PONG" and pong[1] is False, pong
        print("rogue_rejected", flush=True)
