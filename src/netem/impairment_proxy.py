"""Programmable Cross-Platform Network Impairment & Migration Proxy.

Sits transparently between Edge AIoT Clients and the Dual-Transport Broker:
  - QUIC UDP Proxy (client -> 24567 -> broker 14567):
      Real UDP datagram forwarding with configurable one-way latency, jitter,
      Bernoulli / Gilbert-Elliott bursty packet drop, and per-client-port
      upstream UDP sockets so QUIC Connection Migration genuinely changes
      the broker-observed peer (IP, port) while preserving the QUIC CID.
  - TCP+TLS Proxy (client -> 28883 -> broker 18883):
      Real ordered TCP byte-stream forwarding with identical base RTT + jitter,
      MSS-level loss recovery & Head-of-Line (HoL) blocking stalls on the
      single TCP stream, and instant socket teardown (RST) on IP Handover.
"""

from __future__ import annotations

import asyncio
import random
import socket
import struct
import time
from typing import Dict, Optional, Set, Tuple

from src.metrics.collector import MetricsCollector, NetworkProfile

MSS_BYTES = 1200


class _GilbertElliottLoss:
    """Two-state Markov packet loss model (Good / Bad burst state) or Bernoulli."""

    def __init__(self) -> None:
        self._in_burst = False

    def should_drop(self, loss_rate: float, burst_mode: bool) -> bool:
        if loss_rate <= 0.0:
            self._in_burst = False
            return False
        if not burst_mode:
            return random.random() < loss_rate
        # Gilbert-Elliott: average burst length ~3 packets, steady-state loss ~= loss_rate
        p_stay_bad = 0.65
        p_bad_to_good = 1.0 - p_stay_bad
        p_loss_in_bad = 0.75
        target_bad_frac = min(0.95, loss_rate / p_loss_in_bad)
        p_good_to_bad = (target_bad_frac * p_bad_to_good) / max(1e-6, 1.0 - target_bad_frac)
        if self._in_burst:
            if random.random() < p_bad_to_good:
                self._in_burst = False
            return random.random() < p_loss_in_bad
        else:
            if random.random() < p_good_to_bad:
                self._in_burst = True
                return random.random() < p_loss_in_bad
            return False


class _UpstreamUdpClientProtocol(asyncio.DatagramProtocol):
    """Per-client-endpoint upstream UDP socket talking to the QUIC Broker."""

    def __init__(self, proxy: "QuicUdpImpairmentProxy", client_addr: Tuple[str, int]) -> None:
        self.proxy = proxy
        self.client_addr = client_addr
        self.transport: Optional[asyncio.DatagramTransport] = None
        self.last_active = time.monotonic()

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr: Tuple[str, int]) -> None:
        self.last_active = time.monotonic()
        self.proxy.schedule_downlink(self.client_addr, data)


class _FrontendUdpServerProtocol(asyncio.DatagramProtocol):
    """Frontend UDP listener receiving QUIC datagrams from Edge QUIC client."""

    def __init__(self, proxy: "QuicUdpImpairmentProxy") -> None:
        self.proxy = proxy
        self.transport: Optional[asyncio.DatagramTransport] = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr: Tuple[str, int]) -> None:
        self.proxy.handle_uplink(addr, data)


class QuicUdpImpairmentProxy:
    """Real UDP datagram proxy applying delay, jitter, and genuine packet loss to QUIC."""

    def __init__(
        self,
        metrics: MetricsCollector,
        listen_host: str = "127.0.0.1",
        listen_port: int = 24567,
        target_host: str = "127.0.0.1",
        target_port: int = 14567,
    ) -> None:
        self.metrics = metrics
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.target_addr = (target_host, target_port)

        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._frontend_transport: Optional[asyncio.DatagramTransport] = None
        self._frontend_proto: Optional[_FrontendUdpServerProtocol] = None
        # Map client (ip, port) -> dedicated upstream UDP protocol (preserves distinct port on migration!)
        self._upstreams: Dict[Tuple[str, int], _UpstreamUdpClientProtocol] = {}
        self._upstream_lock = asyncio.Lock()
        self._pending_tasks: Set[asyncio.Task] = set()
        self._uplink_loss = _GilbertElliottLoss()
        self._downlink_loss = _GilbertElliottLoss()
        self._last_up_deliver: Dict[Tuple[str, int], float] = {}
        self._last_down_deliver: Dict[Tuple[str, int], float] = {}
        self._cleanup_task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        transport, proto = await self._loop.create_datagram_endpoint(
            lambda: _FrontendUdpServerProtocol(self),
            local_addr=(self.listen_host, self.listen_port),
        )
        self._frontend_transport = transport  # type: ignore[assignment]
        self._frontend_proto = proto  # type: ignore[assignment]
        self._cleanup_task = asyncio.create_task(self._cleanup_stale_upstreams())

    async def stop(self) -> None:
        if self._cleanup_task is not None:
            self._cleanup_task.cancel()
        for t in list(self._pending_tasks):
            t.cancel()
        self._pending_tasks.clear()
        for up in list(self._upstreams.values()):
            if up.transport is not None:
                up.transport.close()
        self._upstreams.clear()
        if self._frontend_transport is not None:
            self._frontend_transport.close()
            self._frontend_transport = None

    def _one_way_delay_s(self) -> float:
        p = self.metrics.profile
        half_rtt = max(0.0, p.base_rtt_ms / 2.0)
        jitter = random.gauss(0.0, p.jitter_ms / 2.0) if p.jitter_ms > 0 else 0.0
        return max(0.0, (half_rtt + jitter) / 1000.0)

    def _fifo_sleep_s(self, tracker: Dict[Tuple[str, int], float], key: Tuple[str, int]) -> float:
        now = time.monotonic()
        target = now + self._one_way_delay_s()
        prev = tracker.get(key, 0.0)
        if target < prev + 0.00015:
            target = prev + 0.00015
        tracker[key] = target
        return max(0.0, target - now)

    def handle_uplink(self, client_addr: Tuple[str, int], data: bytes) -> None:
        if self._loop is None:
            return
        delay = self._fifo_sleep_s(self._last_up_deliver, client_addr)
        task = self._loop.create_task(self._forward_uplink(client_addr, data, delay))
        self._pending_tasks.add(task)
        task.add_done_callback(self._pending_tasks.discard)

    async def _get_or_create_upstream(self, client_addr: Tuple[str, int]) -> _UpstreamUdpClientProtocol:
        up = self._upstreams.get(client_addr)
        if up is not None and up.transport is not None and not up.transport.is_closing():
            up.last_active = time.monotonic()
            return up
        async with self._upstream_lock:
            up = self._upstreams.get(client_addr)
            if up is not None and up.transport is not None and not up.transport.is_closing():
                up.last_active = time.monotonic()
                return up
            assert self._loop is not None
            transport, proto = await self._loop.create_datagram_endpoint(
                lambda: _UpstreamUdpClientProtocol(self, client_addr),
                local_addr=("127.0.0.1", 0),
                remote_addr=self.target_addr,
            )
            proto.transport = transport  # type: ignore[assignment]
            self._upstreams[client_addr] = proto  # type: ignore[assignment]
            return proto  # type: ignore[return-value]

    async def _forward_uplink(self, client_addr: Tuple[str, int], data: bytes, delay: float) -> None:
        p = self.metrics.profile
        # Genuine UDP packet drop (RFC 9000 loss recovery handles retransmission per QUIC stream)
        if self._uplink_loss.should_drop(p.loss_rate, p.burst_mode):
            self.metrics.conn_state["quic"]["udp_dropped"] += 1
            return

        if delay > 0:
            await asyncio.sleep(delay)

        up = await self._get_or_create_upstream(client_addr)
        if up.transport is not None and not up.transport.is_closing():
            up.transport.sendto(data)
            self.metrics.conn_state["quic"]["udp_forwarded"] += 1

    def schedule_downlink(self, client_addr: Tuple[str, int], data: bytes) -> None:
        if self._loop is None:
            return
        delay = self._fifo_sleep_s(self._last_down_deliver, client_addr)
        task = self._loop.create_task(self._forward_downlink(client_addr, data, delay))
        self._pending_tasks.add(task)
        task.add_done_callback(self._pending_tasks.discard)

    async def _forward_downlink(self, client_addr: Tuple[str, int], data: bytes, delay: float) -> None:
        p = self.metrics.profile
        # Asymmetric light downlink drop (half loss rate so ACKs/handshakes stay realistic)
        if self._downlink_loss.should_drop(p.loss_rate * 0.5, p.burst_mode):
            self.metrics.conn_state["quic"]["udp_dropped"] += 1
            return

        if delay > 0:
            await asyncio.sleep(delay)

        if self._frontend_transport is not None and not self._frontend_transport.is_closing():
            self._frontend_transport.sendto(data, client_addr)
            self.metrics.conn_state["quic"]["udp_forwarded"] += 1

    async def _cleanup_stale_upstreams(self) -> None:
        try:
            while True:
                await asyncio.sleep(15.0)
                now = time.monotonic()
                stale = [k for k, v in self._upstreams.items() if now - v.last_active > 90.0]
                for k in stale:
                    up = self._upstreams.pop(k, None)
                    if up and up.transport:
                        up.transport.close()
        except asyncio.CancelledError:
            pass


class TcpImpairmentProxy:
    """Real ordered TCP proxy with base RTT, jitter, single-stream HoL loss recovery, and RST handover."""

    def __init__(
        self,
        metrics: MetricsCollector,
        listen_host: str = "127.0.0.1",
        listen_port: int = 28883,
        target_host: str = "127.0.0.1",
        target_port: int = 18883,
    ) -> None:
        self.metrics = metrics
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.target_host = target_host
        self.target_port = target_port

        self._server: Optional[asyncio.AbstractServer] = None
        self._active_writers: Set[asyncio.StreamWriter] = set()

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_conn,
            host=self.listen_host,
            port=self.listen_port,
        )

    async def stop(self) -> None:
        self.force_reset_all(log=False)
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    def force_reset_all(self, log: bool = True) -> int:
        """Simulate IP change breaking TCP 4-tuple by aborting all active TCP connections (RST)."""
        count = len(self._active_writers) // 2
        for writer in list(self._active_writers):
            try:
                sock = writer.get_extra_info("socket")
                if sock is not None:
                    # Send TCP RST immediately instead of graceful FIN
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            except Exception:
                pass
            try:
                writer.close()
            except Exception:
                pass
        self._active_writers.clear()
        if log and count > 0:
            self.metrics.conn_state["tcp"]["disconnects"] += 1
        return count

    def _one_way_delay_s(self) -> float:
        p = self.metrics.profile
        half_rtt = max(0.0, p.base_rtt_ms / 2.0)
        jitter = random.gauss(0.0, p.jitter_ms / 2.0) if p.jitter_ms > 0 else 0.0
        return max(0.0, (half_rtt + jitter) / 1000.0)

    async def _handle_conn(
        self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter
    ) -> None:
        # Model TCP 3-way handshake 1-RTT traversal across the impaired link
        rtt_s = max(0.0, self.metrics.profile.base_rtt_ms / 1000.0)
        if rtt_s > 0:
            await asyncio.sleep(rtt_s)

        try:
            upstream_reader, upstream_writer = await asyncio.open_connection(
                self.target_host, self.target_port
            )
        except Exception:
            client_writer.close()
            return

        self._active_writers.add(client_writer)
        self._active_writers.add(upstream_writer)

        t1 = asyncio.create_task(self._pipe(client_reader, upstream_writer, is_uplink=True))
        t2 = asyncio.create_task(self._pipe(upstream_reader, client_writer, is_uplink=False))

        try:
            await asyncio.wait([t1, t2], return_when=asyncio.FIRST_COMPLETED)
        finally:
            for t in (t1, t2):
                if not t.done():
                    t.cancel()
            for w in (client_writer, upstream_writer):
                self._active_writers.discard(w)
                try:
                    w.close()
                except Exception:
                    pass

    async def _pipe(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        is_uplink: bool,
    ) -> None:
        loss_model = _GilbertElliottLoss()
        last_deliver = 0.0
        try:
            while True:
                data = await reader.read(32768)
                if not data:
                    break

                # Pipelined TCP CWND flight:
                #  - At 0% loss, all MSS segments in a flight share one-way propagation delay
                #    plus realistic link serialization (~0.2 ms/MSS).
                #  - When an MSS segment drops on the single ordered TCP byte stream, all
                #    subsequent bytes (including urgent MQTT alerts behind a heavy frame)
                #    stall waiting for Fast Retransmit / RTO (TCP Head-of-Line Blocking).
                p = self.metrics.profile
                effective_loss = p.loss_rate if is_uplink else p.loss_rate * 0.5
                offset = 0
                consecutive_drops = 0
                first_in_flight = True

                while offset < len(data):
                    chunk = data[offset : offset + MSS_BYTES]
                    offset += MSS_BYTES

                    now = time.monotonic()
                    if first_in_flight:
                        first_in_flight = False
                        target = max(last_deliver + 0.0002, now + self._one_way_delay_s())
                    else:
                        # Pipelined MSS serialization spacing (~48 Mbps)
                        target = max(last_deliver + 0.0002, now)

                    if effective_loss > 0.0 and loss_model.should_drop(effective_loss, p.burst_mode):
                        consecutive_drops += 1
                        self.metrics.conn_state["tcp"]["tcp_segments_impaired"] += 1
                        self.metrics.conn_state["tcp"]["hol_stalls"] += 1
                        # TCP Fast Retransmit (~1.4 RTT) on single loss, RFC 6298 RTO backoff on burst
                        rtt_ms = max(20.0, p.base_rtt_ms)
                        if consecutive_drops == 1:
                            stall_ms = rtt_ms * 1.4 + random.uniform(4.0, 16.0)
                        else:
                            stall_ms = min(1000.0, max(200.0, rtt_ms * (2.2 * consecutive_drops)))
                        target += stall_ms / 1000.0
                    else:
                        consecutive_drops = 0

                    sleep_s = target - time.monotonic()
                    if sleep_s > 0:
                        await asyncio.sleep(sleep_s)
                    last_deliver = time.monotonic()

                    writer.write(chunk)
                    await writer.drain()
        except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError, OSError):
            pass


class NetworkImpairmentManager:
    """Coordinates both QUIC (UDP) and TCP+TLS impairment proxies and presets."""

    PRESETS: Dict[str, NetworkProfile] = {
        "baseline": NetworkProfile(
            base_rtt_ms=15.0,
            jitter_ms=2.0,
            loss_rate=0.0,
            burst_mode=False,
            quic_multistream=True,
            preset_name="baseline",
        ),
        "weak_net": NetworkProfile(
            base_rtt_ms=65.0,
            jitter_ms=15.0,
            loss_rate=0.10,
            burst_mode=False,
            quic_multistream=True,
            preset_name="weak_net",
        ),
        "burst_loss": NetworkProfile(
            base_rtt_ms=90.0,
            jitter_ms=25.0,
            loss_rate=0.15,
            burst_mode=True,
            quic_multistream=True,
            preset_name="burst_loss",
        ),
        "mobile_lte": NetworkProfile(
            base_rtt_ms=45.0,
            jitter_ms=12.0,
            loss_rate=0.04,
            burst_mode=False,
            quic_multistream=True,
            preset_name="mobile_lte",
        ),
    }

    def __init__(
        self,
        metrics: MetricsCollector,
        quic_listen_port: int = 24567,
        quic_target_port: int = 14567,
        tcp_listen_port: int = 28883,
        tcp_target_port: int = 18883,
    ) -> None:
        self.metrics = metrics
        self.quic_proxy = QuicUdpImpairmentProxy(
            metrics=metrics,
            listen_port=quic_listen_port,
            target_port=quic_target_port,
        )
        self.tcp_proxy = TcpImpairmentProxy(
            metrics=metrics,
            listen_port=tcp_listen_port,
            target_port=tcp_target_port,
        )

    async def start(self) -> None:
        await self.quic_proxy.start()
        await self.tcp_proxy.start()
        self.metrics.log_event(
            "netem",
            "info",
            "PROXY_READY",
            f"網路劣化代理啟動 — QUIC UDP:{self.quic_proxy.listen_port} | TCP:{self.tcp_proxy.listen_port}",
        )

    async def stop(self) -> None:
        await self.quic_proxy.stop()
        await self.tcp_proxy.stop()

    def apply_profile(
        self,
        *,
        base_rtt_ms: Optional[float] = None,
        jitter_ms: Optional[float] = None,
        loss_rate: Optional[float] = None,
        burst_mode: Optional[bool] = None,
        quic_multistream: Optional[bool] = None,
        preset_name: Optional[str] = None,
    ) -> NetworkProfile:
        if preset_name and preset_name in self.PRESETS:
            src = self.PRESETS[preset_name]
            self.metrics.profile = NetworkProfile(
                base_rtt_ms=src.base_rtt_ms,
                jitter_ms=src.jitter_ms,
                loss_rate=src.loss_rate,
                burst_mode=src.burst_mode,
                quic_multistream=self.metrics.profile.quic_multistream,
                preset_name=preset_name,
            )
        p = self.metrics.profile
        if base_rtt_ms is not None:
            p.base_rtt_ms = max(0.0, min(400.0, float(base_rtt_ms)))
            p.preset_name = preset_name or "custom"
        if jitter_ms is not None:
            p.jitter_ms = max(0.0, min(150.0, float(jitter_ms)))
            p.preset_name = preset_name or "custom"
        if loss_rate is not None:
            p.loss_rate = max(0.0, min(0.35, float(loss_rate)))
            p.preset_name = preset_name or "custom"
        if burst_mode is not None:
            p.burst_mode = bool(burst_mode)
        if quic_multistream is not None:
            p.quic_multistream = bool(quic_multistream)

        self.metrics.add_marker(
            f"RTT {p.base_rtt_ms:.0f}ms / Loss {p.loss_rate * 100:.0f}%",
            kind="profile",
        )
        self.metrics.log_event(
            "netem",
            "warn" if p.loss_rate >= 0.08 else "info",
            "NETEM_UPDATE",
            f"網路條件更新：RTT={p.base_rtt_ms:.0f}ms, Jitter=±{p.jitter_ms:.0f}ms, "
            f"Loss={p.loss_rate * 100:.1f}% ({'突發丟包' if p.burst_mode else '隨機丟包'}), "
            f"QUIC Multi-Stream={'ON' if p.quic_multistream else 'OFF'}",
        )
        return p
