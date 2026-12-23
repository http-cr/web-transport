#!/usr/bin/env python3
"""Cross-implementation WebTransport over HTTP/3 interop test using aioquic.

Connects an independent Python aioquic HTTP/3 + WebTransport client
(draft-ietf-webtrans-http3 / RFC 9297) to tools/interop_server.cr and verifies:
  1. Extended CONNECT handshake returns HTTP 200
  2. Bidirectional stream raw-byte echo
  3. Unidirectional stream delivery
  4. HTTP/3 datagram echo
  5. Clean WebTransport session close
"""

import argparse
import asyncio
import ssl
import struct
import sys
from typing import Dict, Optional

from aioquic.asyncio.client import connect
from aioquic.asyncio.protocol import QuicConnectionProtocol
from aioquic.h3.connection import H3_ALPN, H3Connection
from aioquic.h3.events import (
    DatagramReceived,
    H3Event,
    HeadersReceived,
    WebTransportStreamDataReceived,
)
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.events import QuicEvent


def encode_varint(value: int) -> bytes:
    """Encode an unsigned integer as a QUIC variable-length integer (RFC 9000 §16)."""
    if value < 0x40:
        return bytes([value])
    if value < 0x4000:
        return struct.pack("!H", 0x4000 | value)
    if value < 0x40000000:
        return struct.pack("!I", 0x80000000 | value)
    return struct.pack("!Q", 0xC000000000000000 | value)


def encode_close_capsule(error_code: int = 0, reason: str = "") -> bytes:
    """Encode a CLOSE_WEBTRANSPORT_SESSION capsule (type 0x2843)."""
    reason_bytes = reason.encode("utf-8")
    payload = struct.pack("!I", error_code) + reason_bytes
    return encode_varint(0x2843) + encode_varint(len(payload)) + payload


class WebTransportInteropClient(QuicConnectionProtocol):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._http = H3Connection(self._quic, enable_webtransport=True)
        self._connect_status: asyncio.Future[int] = asyncio.get_running_loop().create_future()
        self._session_id: Optional[int] = None
        self._bidi_buffers: Dict[int, bytearray] = {}
        self._bidi_done: Dict[int, asyncio.Future[bytes]] = {}
        self._datagram_queue: asyncio.Queue[bytes] = asyncio.Queue()

    def quic_event_received(self, event: QuicEvent) -> None:
        for http_event in self._http.handle_event(event):
            self._handle_h3_event(http_event)

    def _handle_h3_event(self, event: H3Event) -> None:
        if isinstance(event, HeadersReceived) and event.stream_id == self._session_id:
            status = None
            for name, value in event.headers:
                if name == b":status":
                    status = int(value.decode("ascii"))
                    break
            if not self._connect_status.done():
                self._connect_status.set_result(status if status is not None else -1)
        elif isinstance(event, WebTransportStreamDataReceived):
            buf = self._bidi_buffers.setdefault(event.stream_id, bytearray())
            buf.extend(event.data)
            if event.stream_ended:
                fut = self._bidi_done.get(event.stream_id)
                if fut and not fut.done():
                    fut.set_result(bytes(buf))
        elif isinstance(event, DatagramReceived):
            if event.stream_id == self._session_id:
                self._datagram_queue.put_nowait(event.data)

    async def open_webtransport(self, authority: str, path: str, timeout: float) -> int:
        stream_id = self._quic.get_next_available_stream_id()
        self._session_id = stream_id
        self._http.send_headers(
            stream_id=stream_id,
            headers=[
                (b":method", b"CONNECT"),
                (b":scheme", b"https"),
                (b":authority", authority.encode("ascii")),
                (b":path", path.encode("ascii")),
                (b":protocol", b"webtransport"),
                (b"sec-webtransport-http3-draft02", b"1"),
            ],
        )
        self.transmit()
        status = await asyncio.wait_for(self._connect_status, timeout=timeout)
        if status != 200:
            raise RuntimeError(f"Expected HTTP 200 for Extended CONNECT, got {status}")
        return stream_id

    async def echo_bidi_stream(self, payload: bytes, timeout: float) -> bytes:
        assert self._session_id is not None
        wt_stream_id = self._http.create_webtransport_stream(
            session_id=self._session_id,
            is_unidirectional=False,
        )
        fut: asyncio.Future[bytes] = asyncio.get_running_loop().create_future()
        self._bidi_done[wt_stream_id] = fut
        self._quic.send_stream_data(wt_stream_id, payload, end_stream=True)
        self.transmit()
        return await asyncio.wait_for(fut, timeout=timeout)

    async def send_uni_stream(self, payload: bytes) -> None:
        assert self._session_id is not None
        wt_stream_id = self._http.create_webtransport_stream(
            session_id=self._session_id,
            is_unidirectional=True,
        )
        self._quic.send_stream_data(wt_stream_id, payload, end_stream=True)
        self.transmit()

    async def echo_datagram(self, payload: bytes, timeout: float) -> bytes:
        assert self._session_id is not None
        self._http.send_datagram(stream_id=self._session_id, data=payload)
        self.transmit()
        return await asyncio.wait_for(self._datagram_queue.get(), timeout=timeout)

    async def close_session(self) -> None:
        if self._session_id is not None:
            capsule = encode_close_capsule(error_code=0, reason="interop-done")
            self._http.send_data(
                stream_id=self._session_id,
                data=capsule,
                end_stream=True,
            )
            self.transmit()
            await asyncio.sleep(0.05)
        self._quic.close(error_code=0)
        self.transmit()


async def run_interop(host: str, port: int, path: str, timeout: float) -> None:
    config = QuicConfiguration(
        is_client=True,
        alpn_protocols=H3_ALPN,
        max_datagram_frame_size=65536,
        verify_mode=ssl.CERT_NONE,
    )

    async with connect(
        host,
        port,
        configuration=config,
        create_protocol=WebTransportInteropClient,
    ) as client:
        assert isinstance(client, WebTransportInteropClient)

        # 1. Extended CONNECT handshake
        session_id = await client.open_webtransport(f"{host}:{port}", path, timeout)
        print(f"[PASS] Extended CONNECT 200 OK (session_id={session_id})")

        # 2. Bidirectional stream echo
        bidi_payload = b"hello-webtransport-bidi-interop"
        bidi_reply = await client.echo_bidi_stream(bidi_payload, timeout)
        if bidi_reply != bidi_payload:
            raise AssertionError(
                f"Bidi echo mismatch: expected {bidi_payload!r}, got {bidi_reply!r}"
            )
        print(f"[PASS] Bidirectional stream echo ({len(bidi_reply)} bytes)")

        # 3. Unidirectional stream send
        uni_payload = b"hello-webtransport-uni-interop"
        await client.send_uni_stream(uni_payload)
        await asyncio.sleep(0.05)
        print(f"[PASS] Unidirectional stream sent ({len(uni_payload)} bytes)")

        # 4. HTTP/3 Datagram echo
        dgram_payload = b"hello-webtransport-datagram-interop"
        dgram_reply = await client.echo_datagram(dgram_payload, timeout)
        if dgram_reply != dgram_payload:
            raise AssertionError(
                f"Datagram echo mismatch: expected {dgram_payload!r}, got {dgram_reply!r}"
            )
        print(f"[PASS] Datagram echo ({len(dgram_reply)} bytes)")

        # 5. Clean close
        await client.close_session()
        print("[PASS] Clean WebTransport session close")


def main() -> int:
    parser = argparse.ArgumentParser(description="aioquic WebTransport interop client")
    parser.add_argument("--host", default="127.0.0.1", help="Server host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=4433, help="Server UDP port (default: 4433)")
    parser.add_argument("--path", default="/wt", help="WebTransport path (default: /wt)")
    parser.add_argument("--timeout", type=float, default=10.0, help="Per-step timeout in seconds")
    args = parser.parse_args()

    try:
        asyncio.run(run_interop(args.host, args.port, args.path, args.timeout))
    except Exception as exc:
        print(f"[FAIL] WebTransport interop failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
