"""The aioquic half of the interoperability test; see tools/support/service.cr.

    interop_aioquic.py server HOST PORT CERTIFICATE KEY
    interop_aioquic.py client HOST PORT CA_CERTIFICATE

The client fails with an exception at the first check that fails.
"""

import argparse
import asyncio
import hashlib
import os
import struct

from aioquic.asyncio import QuicConnectionProtocol, serve
from aioquic.asyncio.client import connect
from aioquic.buffer import Buffer, encode_uint_var
from aioquic.h3.connection import H3_ALPN, H3Connection
from aioquic.h3.events import (
    DataReceived,
    DatagramReceived,
    HeadersReceived,
    WebTransportStreamDataReceived,
)
from aioquic.quic import events
from aioquic.quic.configuration import QuicConfiguration

CLOSE_SESSION = 0x2843
BUFFERED_STREAM_REJECTED = 0x3994BD84
SESSION_GONE = 0x170D7B68


def to_http3(code: int) -> int:
    return 0x52E4A40FA8DB + code + code // 0x1E


def close_capsule(code: int, reason: str) -> bytes:
    value = struct.pack("!I", code) + reason.encode()
    return encode_uint_var(CLOSE_SESSION) + encode_uint_var(len(value)) + value


def parse_close(data: bytes) -> tuple[int, str]:
    """The code and reason of the only capsule in data."""
    buffer = Buffer(data=data)
    assert buffer.pull_uint_var() == CLOSE_SESSION
    value = buffer.pull_bytes(buffer.pull_uint_var())
    assert buffer.eof()
    return struct.unpack("!I", value[:4])[0], value[4:].decode()


def is_unidirectional(stream_id: int) -> bool:
    return bool(stream_id & 2)


class Protocol(QuicConnectionProtocol):
    """What both sides have in common."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.http = H3Connection(self._quic, enable_webtransport=True)

    def open(self, session: int, data: bytes, unidirectional=False, end=True) -> int:
        stream_id = self.http.create_webtransport_stream(session, unidirectional)
        self._quic.send_stream_data(stream_id, data, end)
        self.transmit()
        return stream_id

    def write(self, stream_id: int, data: bytes, end=False) -> None:
        self._quic.send_stream_data(stream_id, data, end)
        self.transmit()

    def close_session(self, session: int, code: int, reason: str) -> None:
        self.http.send_data(session, close_capsule(code, reason), True)
        self.transmit()


class ServerProtocol(Protocol):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._paths: dict[int, str] = {}
        self._bodies: dict[int, bytes] = {}

    def quic_event_received(self, event) -> None:
        if isinstance(event, events.StreamReset):
            # In the other direction.
            self._quic.reset_stream(event.stream_id, event.error_code)
        for http_event in self.http.handle_event(event):
            if isinstance(http_event, HeadersReceived):
                self._begin(http_event.stream_id, dict(http_event.headers))
            elif isinstance(http_event, DatagramReceived):
                self.http.send_datagram(http_event.stream_id, http_event.data)
            elif isinstance(http_event, WebTransportStreamDataReceived):
                self._data(http_event)
            elif isinstance(http_event, DataReceived) and http_event.stream_ended:
                self.http.send_data(http_event.stream_id, b"", True)
        self.transmit()

    def _begin(self, session: int, headers: dict[bytes, bytes]) -> None:
        assert headers[b":protocol"] == b"webtransport"
        path = self._paths[session] = headers[b":path"].decode()
        accepted = path in ("/echo", "/greet", "/close?code=7&reason=bye")
        status = b"200" if accepted else b"404"
        fields = [(b":status", status)]
        if b"wt-available-protocols" in headers:
            last = headers[b"wt-available-protocols"].split(b", ")[-1]
            fields.append((b"wt-protocol", last))
        self.http.send_headers(session, fields, not accepted)
        if path == "/greet":
            for index in range(10):
                self.open(session, f"uni {index}".encode(), True)
                self.open(session, f"bidi {index}".encode())

    def _data(self, event) -> None:
        if self._paths[event.session_id] != "/echo":
            if self._paths[event.session_id].startswith("/close"):
                self.close_session(event.session_id, 7, "bye")
            return
        if not is_unidirectional(event.stream_id):
            self.write(event.stream_id, event.data, event.stream_ended)
            return
        body = self._bodies.get(event.stream_id, b"") + event.data
        self._bodies[event.stream_id] = body
        if event.stream_ended:
            self.open(event.session_id, body, True)


async def run_server(args: argparse.Namespace) -> None:
    configuration = QuicConfiguration(
        is_client=False, alpn_protocols=H3_ALPN, max_datagram_frame_size=65535
    )
    configuration.load_cert_chain(args.certificate, args.key)
    await serve(
        args.host,
        args.port,
        configuration=configuration,
        create_protocol=ServerProtocol,
    )
    print("READY", flush=True)
    await asyncio.Future()


class Incoming:
    def __init__(self) -> None:
        self.data = b""
        self.ended = False
        self.reset: int | None = None
        self.stopped: int | None = None

    @property
    def over(self) -> bool:
        return self.ended or self.reset is not None


class ClientProtocol(Protocol):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.responses: dict[int, dict[bytes, bytes]] = {}
        self.streams: dict[int, Incoming] = {}
        self.accepted: list[int] = []
        self.datagrams: list[bytes] = []
        self.closed: int | None = None
        self._changed = asyncio.Event()

    def stream(self, stream_id: int) -> Incoming:
        return self.streams.setdefault(stream_id, Incoming())

    def quic_event_received(self, event) -> None:
        if isinstance(event, events.StreamReset):
            self.stream(event.stream_id).reset = event.error_code
        elif isinstance(event, events.StopSendingReceived):
            self.stream(event.stream_id).stopped = event.error_code
        elif isinstance(event, events.ConnectionTerminated):
            self.closed = event.error_code
        for http_event in self.http.handle_event(event):
            if isinstance(http_event, DatagramReceived):
                self.datagrams.append(http_event.data)
            elif isinstance(http_event, HeadersReceived):
                self.responses[http_event.stream_id] = dict(http_event.headers)
            elif isinstance(
                http_event, (DataReceived, WebTransportStreamDataReceived)
            ):
                stream_id = http_event.stream_id
                # Server-initiated.
                if stream_id & 1 and stream_id not in self.streams:
                    self.accepted.append(stream_id)
                stream = self.stream(stream_id)
                stream.data += http_event.data
                stream.ended = stream.ended or http_event.stream_ended
        self._changed.set()

    async def wait_for(self, condition) -> None:
        async with asyncio.timeout(60):
            while not condition():
                assert self.closed is None, f"connection closed with {self.closed}"
                self._changed.clear()
                await self._changed.wait()

    def request(self, path: str, *headers) -> int:
        session = self._quic.get_next_available_stream_id()
        fields = [
            (b":method", b"CONNECT"),
            (b":scheme", b"https"),
            (b":authority", b"localhost"),
            (b":path", path.encode()),
            (b":protocol", b"webtransport"),
        ]
        self.http.send_headers(session, fields + list(headers))
        self.transmit()
        return session

    async def connect_session(self, path: str, *headers) -> int:
        session = self.request(path, *headers)
        await self.wait_for(lambda: session in self.responses)
        status = self.responses[session][b":status"]
        assert status == b"200", status
        return session

    async def read(self, stream_id: int) -> bytes:
        stream = self.stream(stream_id)
        await self.wait_for(lambda: stream.over)
        assert stream.reset is None, f"reset with {stream.reset}"
        return stream.data

    async def echo(self, session: int, data: bytes) -> bool:
        return await self.read(self.open(session, data)) == data

    async def settle(self) -> None:
        """Waits until the server has received everything."""
        await self.ping()


def check(what: str, passed: bool) -> None:
    assert passed, what
    print(f"ok: {what}", flush=True)


async def check_use(client: ClientProtocol) -> None:
    session = await client.connect_session(
        "/echo?name=aioquic", (b"wt-available-protocols", b'"one", "two"')
    )
    response = client.responses[session]
    check("application protocol", response[b"wt-protocol"] == b'"two"')
    check("bidirectional stream", await client.echo(session, b"hello"))
    client.open(session, b"one way", True)
    await client.wait_for(lambda: client.accepted)
    reply = await client.read(client.accepted.pop())
    check("unidirectional stream", reply == b"one way")

    client.http.send_datagram(session, b"datagram")
    client.transmit()
    await client.wait_for(lambda: client.datagrams)
    check("datagram", client.datagrams == [b"datagram"])

    results = [await client.echo(session, b"%d" % index) for index in range(300)]
    check("300 streams after each other", all(results))
    data = [os.urandom(5000) for _ in range(100)]
    results = await asyncio.gather(*(client.echo(session, item) for item in data))
    check("100 streams at a time", all(results))
    check("5 MB", await client.echo(session, os.urandom(5_000_000)))

    stream_id = client.open(session, b"x", end=False)
    await client.wait_for(lambda: client.stream(stream_id).data)
    client._quic.reset_stream(stream_id, to_http3(1234))
    client.transmit()
    await client.wait_for(lambda: client.stream(stream_id).over)
    check("reset", client.stream(stream_id).reset == to_http3(1234))

    stream_id = client.open(session, b"x", end=False)
    await client.wait_for(lambda: client.stream(stream_id).data)
    client._quic.stop_stream(stream_id, to_http3(99))
    client.transmit()
    await client.settle()
    client.write(stream_id, b"y")
    await client.wait_for(lambda: client.accepted)
    reply = await client.read(client.accepted.pop())
    check("stop sending", reply == b"stopped with 99")

    client.close_session(session, 4_000_000_000, "tschüß")
    await client.wait_for(lambda: client.stream(session).ended)
    other = await client.connect_session("/closed?of=aioquic")
    await client.wait_for(lambda: client.accepted)
    reply = (await client.read(client.accepted.pop())).decode()
    check("close by the client", reply == "4000000000 tschüß")
    client.close_session(other, 0, "")

    session = await client.connect_session("/close?code=7&reason=bye")
    client.open(session, b"x")
    await client.wait_for(lambda: client.stream(session).over)
    closed = parse_close(client.stream(session).data)
    check("close by the server", closed == (7, "bye"))
    client.http.send_data(session, b"", True)

    # The authority is localhost.
    session = client.request("/echo", (b"origin", b"https://evil.example"))
    await client.wait_for(lambda: session in client.responses)
    check("origin", client.responses[session][b":status"] == b"403")
    session = await client.connect_session("/echo", (b"origin", b"https://localhost"))
    client.close_session(session, 0, "")


async def check_early(client: ClientProtocol) -> None:
    session = await client.connect_session("/greet")
    await client.wait_for(
        lambda: len(client.accepted) == 20
        and all(client.streams[stream_id].over for stream_id in client.accepted)
    )
    texts = sorted(client.streams[stream_id].data for stream_id in client.accepted)
    expected = sorted(
        f"{kind} {index}".encode() for kind in ("uni", "bidi") for index in range(10)
    )
    check("streams of the server right after accepting", texts == expected)
    client.accepted.clear()
    client.close_session(session, 0, "")

    session = client.request("/echo")
    client.http.send_datagram(session, b"early")
    client.datagrams.clear()
    check("stream in the same flight", await client.echo(session, b"early"))
    await client.wait_for(lambda: session in client.responses)

    # The rest of the sessions that the server allows.
    sessions = [session]
    while len(sessions) < 16:
        sessions.append(await client.connect_session("/echo"))
    results = await asyncio.gather(*(client.echo(s, b"%d" % s) for s in sessions))
    check("16 sessions", all(results))
    refused = client.request("/echo")
    await client.wait_for(lambda: client.stream(refused).over)
    check("no session more than allowed", client.stream(refused).reset == 0x10B)

    client.http.send_data(session, b"", True)
    client.transmit()
    await client.wait_for(lambda: client.stream(session).ended)
    gone = client.open(session, b"x", end=False)
    await client.wait_for(lambda: client.stream(gone).stopped is not None)
    check("stream of a session that is over", client.stream(gone).stopped == SESSION_GONE)


async def check_abuse(client: ClientProtocol, another) -> None:
    """Things that have broken the server for others once."""
    session = await client.connect_session("/echo")
    quic = client._quic
    # A request that never arrives, a frame of 1 GB that does not, and pieces of headers.
    client.write(quic.get_next_available_stream_id(), b"\x01")
    for _ in range(10):
        broken = await client.connect_session("/echo")
        client.write(broken, b"\x00" + encode_uint_var(1 << 30) + b"\x00")
    # Unidirectional, because aioquic does not know what kind of stream this is, and
    # would not understand the reply in it.
    stream_id = quic.get_next_available_stream_id(is_unidirectional=True)
    for byte in b"\x40\x54" + encode_uint_var(session) + b"pieces":
        client.write(stream_id, bytes([byte]))
        await client.settle()
    client.write(stream_id, b"", True)
    await client.wait_for(lambda: client.accepted)
    reply = await client.read(client.accepted.pop())
    check("stream in pieces", reply == b"pieces")

    for code in (0, 0x10C, to_http3(0), 0x52E4A40FA8F9, 2**62 - 1):
        stream_id = client.open(session, b"x", end=False)
        await client.wait_for(lambda: client.stream(stream_id).data)
        quic.reset_stream(stream_id, code)
    # Without any warning.
    for _ in range(300):
        quic.reset_stream(client.open(session, b"x", True, end=False), to_http3(1))
        await client.settle()
    check("resets", await client.echo(session, b"alive"))

    stream_id = quic.get_next_available_stream_id()
    client.write(stream_id, b"\x40\x41" + encode_uint_var(400) + b"x")
    async with another() as other:
        session = await other.connect_session("/echo")
        check("service for others meanwhile", await other.echo(session, b"alive"))
    await client.wait_for(lambda: client.stream(stream_id).stopped is not None)
    stopped = client.stream(stream_id).stopped
    check("stream without a session", stopped == BUFFERED_STREAM_REJECTED)

    # The stream of the server cannot be a session.
    client.write(quic.get_next_available_stream_id(), b"\x40\x41\x01")
    async with asyncio.timeout(60):
        await client.wait_closed()
    check("impossible session", client.closed == 0x108)


async def run_client(args: argparse.Namespace) -> None:
    def another():
        configuration = QuicConfiguration(
            is_client=True,
            alpn_protocols=H3_ALPN,
            max_datagram_frame_size=65535,
            server_name="localhost",
        )
        configuration.load_verify_locations(args.ca_certificate)
        return connect(
            args.host,
            args.port,
            configuration=configuration,
            create_protocol=ClientProtocol,
        )

    async with another() as client:
        await check_use(client)
    async with another() as client:
        await check_early(client)
    async with another() as client:
        await check_abuse(client, another)
    print("PASSED", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    modes = parser.add_subparsers(required=True)
    server = modes.add_parser("server")
    client = modes.add_parser("client")
    for mode, run, names in (
        (server, run_server, ("certificate", "key")),
        (client, run_client, ("ca_certificate",)),
    ):
        mode.set_defaults(run=run)
        mode.add_argument("host")
        mode.add_argument("port", type=int)
        for name in names:
            mode.add_argument(name)
    args = parser.parse_args()
    asyncio.run(args.run(args))


if __name__ == "__main__":
    main()
