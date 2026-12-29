"""Real-time metrics collector for MQTT over QUIC vs MQTT over TCP+TLS."""

from __future__ import annotations

import csv
import io
import json
import math
import time
from collections import deque
from dataclasses import asdict, dataclass, field
from typing import Any, Callable, Deque, Dict, List, Optional


@dataclass
class NetworkProfile:
    base_rtt_ms: float = 20.0
    jitter_ms: float = 3.0
    loss_rate: float = 0.0  # 0.0 to 0.35
    burst_mode: bool = False
    quic_multistream: bool = True
    preset_name: str = "baseline"


@dataclass
class MessageSample:
    ts: float
    transport: str  # "quic" | "tcp"
    channel: str    # "alert" | "telemetry" | "frame"
    topic: str
    seq: int
    qos: int
    payload_bytes: int
    e2e_ms: float
    ack_ms: Optional[float] = None
    stream_id: Optional[int] = None


@dataclass
class HandshakeRecord:
    ts: float
    transport: str       # "quic" | "tcp"
    mode: str            # "quic_0rtt" | "quic_1rtt" | "tcp_tls"
    handshake_ms: float
    rtt_setting_ms: float
    loss_setting: float
    early_data_accepted: bool = False
    session_resumed: bool = False


@dataclass
class MigrationRecord:
    ts: float
    transport: str
    old_addr: str
    new_addr: str
    disruption_ms: float
    session_preserved: bool
    note: str


@dataclass
class ProtocolEvent:
    ts: float
    transport: str  # "quic" | "tcp" | "netem" | "ai" | "system"
    level: str      # "info" | "warn" | "alert" | "success"
    code: str
    detail: str


def _percentile(values: List[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return round(s[int(k)], 2)
    return round(s[f] + (s[c] - s[f]) * (k - f), 2)


class MetricsCollector:
    """Thread/async-safe in-memory telemetry & benchmark aggregator."""

    def __init__(self, max_samples: int = 400) -> None:
        self.start_ts = time.time()
        self.profile = NetworkProfile()
        self._max_samples = max_samples

        self.samples: Dict[str, Deque[MessageSample]] = {
            "quic": deque(maxlen=max_samples),
            "tcp": deque(maxlen=max_samples),
        }
        self.channel_samples: Dict[str, Dict[str, Deque[MessageSample]]] = {
            "quic": {
                "alert": deque(maxlen=200),
                "telemetry": deque(maxlen=300),
                "frame": deque(maxlen=150),
            },
            "tcp": {
                "alert": deque(maxlen=200),
                "telemetry": deque(maxlen=300),
                "frame": deque(maxlen=150),
            },
        }
        self.sent_counts: Dict[str, Dict[str, int]] = {
            "quic": {"alert": 0, "telemetry": 0, "frame": 0},
            "tcp": {"alert": 0, "telemetry": 0, "frame": 0},
        }
        self.recv_counts: Dict[str, Dict[str, int]] = {
            "quic": {"alert": 0, "telemetry": 0, "frame": 0},
            "tcp": {"alert": 0, "telemetry": 0, "frame": 0},
        }
        self.bytes_received: Dict[str, int] = {"quic": 0, "tcp": 0}
        self.handshakes: Deque[HandshakeRecord] = deque(maxlen=60)
        self.migrations: Deque[MigrationRecord] = deque(maxlen=40)
        self.events: Deque[ProtocolEvent] = deque(maxlen=120)
        self.markers: Deque[Dict[str, Any]] = deque(maxlen=40)

        # Live connection status for each transport
        self.conn_state: Dict[str, Dict[str, Any]] = {
            "quic": {
                "connected": False,
                "peer_addr": "-",
                "cid": "-",
                "migrations": 0,
                "reconnects": 0,
                "last_handshake_ms": 0.0,
                "last_mode": "-",
                "early_data_accepted": False,
                "active_streams": 0,
                "udp_dropped": 0,
                "udp_forwarded": 0,
            },
            "tcp": {
                "connected": False,
                "peer_addr": "-",
                "reconnects": 0,
                "disconnects": 0,
                "last_handshake_ms": 0.0,
                "last_mode": "tcp_tls",
                "hol_stalls": 0,
                "tcp_segments_impaired": 0,
            },
        }

        # Latest Vision / AI state received through each transport
        self.latest_ai: Dict[str, Any] = {
            "source_mode": "synthetic",
            "fps": 0.0,
            "persons": 0,
            "intrusion": False,
            "thermal_alert": False,
            "zone_status": "SAFE",
            "frame_seq": 0,
            "detections": [],
        }
        self.latest_frames_b64: Dict[str, Dict[str, Any]] = {
            "edge": {"seq": 0, "ts": 0.0, "b64": "", "e2e_ms": 0.0},
            "quic": {"seq": 0, "ts": 0.0, "b64": "", "e2e_ms": 0.0, "stream_id": None},
            "tcp": {"seq": 0, "ts": 0.0, "b64": "", "e2e_ms": 0.0},
        }

        self._listeners: List[Callable[[Dict[str, Any]], None]] = []

    def reset_stats(self) -> None:
        for t in ("quic", "tcp"):
            self.samples[t].clear()
            for ch in ("alert", "telemetry", "frame"):
                self.channel_samples[t][ch].clear()
                self.sent_counts[t][ch] = 0
                self.recv_counts[t][ch] = 0
            self.bytes_received[t] = 0
        self.handshakes.clear()
        self.migrations.clear()
        self.markers.clear()
        self.conn_state["quic"]["migrations"] = 0
        self.conn_state["quic"]["udp_dropped"] = 0
        self.conn_state["quic"]["udp_forwarded"] = 0
        self.conn_state["tcp"]["hol_stalls"] = 0
        self.conn_state["tcp"]["tcp_segments_impaired"] = 0
        self.log_event("system", "info", "STATS_RESET", "已重置即時統計與圖表數據")

    def log_event(self, transport: str, level: str, code: str, detail: str) -> None:
        ev = ProtocolEvent(
            ts=round(time.time(), 3),
            transport=transport,
            level=level,
            code=code,
            detail=detail,
        )
        self.events.append(ev)

    def add_marker(self, label: str, kind: str = "handover") -> None:
        self.markers.append({"ts": round(time.time(), 3), "label": label, "kind": kind})

    def record_sent(self, transport: str, channel: str) -> None:
        if transport in self.sent_counts and channel in self.sent_counts[transport]:
            self.sent_counts[transport][channel] += 1

    def record_delivery(
        self,
        transport: str,
        channel: str,
        topic: str,
        seq: int,
        qos: int,
        payload_bytes: int,
        e2e_ms: float,
        stream_id: Optional[int] = None,
    ) -> None:
        now = time.time()
        sample = MessageSample(
            ts=round(now, 3),
            transport=transport,
            channel=channel,
            topic=topic,
            seq=seq,
            qos=qos,
            payload_bytes=payload_bytes,
            e2e_ms=round(max(0.1, e2e_ms), 2),
            stream_id=stream_id,
        )
        self.samples[transport].append(sample)
        if channel in self.channel_samples[transport]:
            self.channel_samples[transport][channel].append(sample)
            self.recv_counts[transport][channel] += 1
        self.bytes_received[transport] += payload_bytes

    def record_handshake(
        self,
        transport: str,
        mode: str,
        handshake_ms: float,
        early_data_accepted: bool = False,
        session_resumed: bool = False,
    ) -> None:
        rec = HandshakeRecord(
            ts=round(time.time(), 3),
            transport=transport,
            mode=mode,
            handshake_ms=round(handshake_ms, 2),
            rtt_setting_ms=self.profile.base_rtt_ms,
            loss_setting=self.profile.loss_rate,
            early_data_accepted=early_data_accepted,
            session_resumed=session_resumed,
        )
        self.handshakes.append(rec)
        self.conn_state[transport]["last_handshake_ms"] = rec.handshake_ms
        self.conn_state[transport]["last_mode"] = mode
        if transport == "quic":
            self.conn_state["quic"]["early_data_accepted"] = early_data_accepted

    def record_migration(
        self,
        transport: str,
        old_addr: str,
        new_addr: str,
        disruption_ms: float,
        session_preserved: bool,
        note: str,
    ) -> None:
        rec = MigrationRecord(
            ts=round(time.time(), 3),
            transport=transport,
            old_addr=old_addr,
            new_addr=new_addr,
            disruption_ms=round(disruption_ms, 2),
            session_preserved=session_preserved,
            note=note,
        )
        self.migrations.append(rec)

    def _summarize_channel(self, transport: str, channel: str) -> Dict[str, Any]:
        buf = list(self.channel_samples[transport][channel])
        # Use last 60 samples for responsive real-time metrics
        recent = buf[-60:]
        vals = [s.e2e_ms for s in recent]
        sent = self.sent_counts[transport][channel]
        recv = self.recv_counts[transport][channel]
        delivery_pct = round(min(100.0, (recv / sent) * 100.0), 1) if sent > 0 else 100.0
        avg = round(sum(vals) / len(vals), 2) if vals else 0.0
        jitter = 0.0
        if len(vals) >= 2:
            diffs = [abs(vals[i] - vals[i - 1]) for i in range(1, len(vals))]
            jitter = round(sum(diffs) / len(diffs), 2)
        return {
            "count": recv,
            "sent": sent,
            "delivery_pct": delivery_pct,
            "avg_ms": avg,
            "p50_ms": _percentile(vals, 50),
            "p95_ms": _percentile(vals, 95),
            "max_ms": round(max(vals), 2) if vals else 0.0,
            "jitter_ms": jitter,
            "latest_ms": vals[-1] if vals else 0.0,
        }

    def snapshot(self, include_frames: bool = True) -> Dict[str, Any]:
        now = time.time()
        summary: Dict[str, Any] = {}
        for t in ("quic", "tcp"):
            all_recent = [s.e2e_ms for s in list(self.samples[t])[-100:]]
            ctrl_recent = [
                s.e2e_ms
                for s in (list(self.channel_samples[t]["alert"])[-40:] + list(self.channel_samples[t]["telemetry"])[-60:])
            ]
            total_sent = sum(self.sent_counts[t].values())
            total_recv = sum(self.recv_counts[t].values())
            summary[t] = {
                "overall_avg_ms": round(sum(all_recent) / len(all_recent), 2) if all_recent else 0.0,
                "ctrl_p50_ms": _percentile(ctrl_recent, 50),
                "ctrl_p95_ms": _percentile(ctrl_recent, 95),
                "ctrl_avg_ms": round(sum(ctrl_recent) / len(ctrl_recent), 2) if ctrl_recent else 0.0,
                "total_sent": total_sent,
                "total_recv": total_recv,
                "delivery_pct": round(min(100.0, (total_recv / total_sent) * 100.0), 1) if total_sent > 0 else 100.0,
                "bytes_received": self.bytes_received[t],
                "channels": {
                    ch: self._summarize_channel(t, ch) for ch in ("alert", "telemetry", "frame")
                },
            }

        # Timeline points for real-time chart (last 90 control/telemetry/alert samples per transport)
        timeline = {
            "quic": [
                {"ts": s.ts, "e2e_ms": s.e2e_ms, "ch": s.channel, "seq": s.seq}
                for s in list(self.samples["quic"])[-120:]
                if s.channel in ("alert", "telemetry")
            ][-90:],
            "tcp": [
                {"ts": s.ts, "e2e_ms": s.e2e_ms, "ch": s.channel, "seq": s.seq}
                for s in list(self.samples["tcp"])[-120:]
                if s.channel in ("alert", "telemetry")
            ][-90:],
            "markers": [m for m in self.markers if now - m["ts"] < 120],
        }

        payload: Dict[str, Any] = {
            "ts": round(now, 3),
            "uptime_s": round(now - self.start_ts, 1),
            "profile": asdict(self.profile),
            "conn": self.conn_state,
            "summary": summary,
            "timeline": timeline,
            "handshakes": [asdict(h) for h in list(self.handshakes)[-16:]],
            "migrations": [asdict(m) for m in list(self.migrations)[-12:]],
            "events": [asdict(e) for e in list(self.events)[-45:]],
            "ai": self.latest_ai,
        }
        if include_frames:
            payload["frames"] = self.latest_frames_b64
        return payload

    def export_csv(self) -> str:
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(
            ["timestamp", "transport", "channel", "topic", "seq", "qos", "payload_bytes", "e2e_ms", "stream_id"]
        )
        merged = sorted(list(self.samples["quic"]) + list(self.samples["tcp"]), key=lambda x: x.ts)
        for s in merged:
            writer.writerow(
                [s.ts, s.transport, s.channel, s.topic, s.seq, s.qos, s.payload_bytes, s.e2e_ms, s.stream_id or ""]
            )
        return buf.getvalue()

    def export_json(self) -> str:
        return json.dumps(self.snapshot(include_frames=False), ensure_ascii=False, indent=2)
