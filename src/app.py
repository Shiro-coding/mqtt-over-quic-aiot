"""FastAPI Orchestrator & Real-Time WebSocket Server for MQTT-over-QUIC AIoT Platform.

Coordinates:
  - DualTransportMqttBroker (TCP+TLS 1.3 + QUIC RFC 9000)
  - NetworkImpairmentManager (Cross-platform UDP/TCP Impairment & Handover Proxy)
  - EdgeAIVisionEngine (OpenCV motion/intrusion/thermal detection)
  - Dual Edge Clients (EdgeMqttQuicClient + EdgeMqttTcpClient)
  - Live Web Dashboard & Benchmark Export APIs
"""

from __future__ import annotations

import asyncio
import json
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, Optional, Set

from fastapi import FastAPI, File, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from src.broker.dual_broker import DualTransportMqttBroker
from src.edge.ai_vision import EdgeAIVisionEngine
from src.edge.edge_clients import EdgeMqttQuicClient, EdgeMqttTcpClient
from src.metrics.collector import MetricsCollector
from src.netem.impairment_proxy import NetworkImpairmentManager

BASE_DIR = Path(__file__).resolve().parent.parent
WEB_DIR = BASE_DIR / "web"
CERT_DIR = BASE_DIR / "certs"


class NetemUpdateRequest(BaseModel):
    base_rtt_ms: Optional[float] = None
    jitter_ms: Optional[float] = None
    loss_rate: Optional[float] = None
    burst_mode: Optional[bool] = None
    quic_multistream: Optional[bool] = None
    preset_name: Optional[str] = None


class SourceModeRequest(BaseModel):
    mode: str  # "synthetic" | "browser" | "webcam"


class PlatformRuntime:
    """Owns all live protocol servers, proxies, AI vision engine, and Edge clients."""

    def __init__(self) -> None:
        self.metrics = MetricsCollector()
        self.broker = DualTransportMqttBroker(
            metrics=self.metrics,
            cert_dir=CERT_DIR,
            tcp_port=18883,
            quic_port=14567,
        )
        self.netem = NetworkImpairmentManager(
            metrics=self.metrics,
            quic_listen_port=24567,
            quic_target_port=14567,
            tcp_listen_port=28883,
            tcp_target_port=18883,
        )
        self.vision = EdgeAIVisionEngine(width=480, height=270)
        self.quic_client = EdgeMqttQuicClient(metrics=self.metrics, port=24567)
        self.tcp_client = EdgeMqttTcpClient(metrics=self.metrics, port=28883)

        self._edge_task: Optional[asyncio.Task] = None
        self._ws_clients: Set[WebSocket] = set()
        self._ws_broadcast_task: Optional[asyncio.Task] = None
        self._running = False
        self._paused_for_bench = False
        self._seq = 0

    async def start(self) -> None:
        self._running = True
        await self.broker.start()
        await self.netem.start()
        self.netem.apply_profile(preset_name="baseline")

        # Sequential clean initial handshake (QUIC 1-RTT acquires TLS 1.3 Session Ticket for 0-RTT)
        await self.tcp_client.connect()
        await self.quic_client.connect(use_zero_rtt=False)
        # Allow NewSessionTicket to arrive from Broker over QUIC
        await asyncio.sleep(0.15)
        # Do one clean 0-RTT reconnect right at startup so dashboard shows all 3 handshake modes immediately!
        await self.quic_client.connect(use_zero_rtt=True)

        self._edge_task = asyncio.create_task(self._edge_publish_loop())
        self._ws_broadcast_task = asyncio.create_task(self._ws_broadcast_loop())
        self.metrics.log_event(
            "system",
            "success",
            "PLATFORM_LIVE",
            "Edge AIoT 雙協議即時監控與傳輸效能系統已就緒（同步發送 QUIC 與 TCP+TLS）",
        )

    async def stop(self) -> None:
        self._running = False
        for t in (self._edge_task, self._ws_broadcast_task):
            if t is not None:
                t.cancel()
        await asyncio.gather(
            self.quic_client.close(),
            self.tcp_client.close(),
            return_exceptions=True,
        )
        await self.netem.stop()
        await self.broker.stop()

    async def _edge_publish_loop(self) -> None:
        """Continuously runs OpenCV Edge AI and publishes identical MQTT payloads to QUIC & TCP."""
        last_fps_ts = time.perf_counter()
        frame_counter = 0
        last_alert_ts = 0.0

        try:
            while self._running:
                tick_start = time.perf_counter()
                if self._paused_for_bench:
                    await asyncio.sleep(0.1)
                    continue

                # Run OpenCV frame capture + AI detection in worker thread to keep asyncio loop ultra-responsive
                res = await asyncio.to_thread(self.vision.process_next_frame)
                self._seq += 1
                frame_counter += 1

                now_perf = time.perf_counter()
                if now_perf - last_fps_ts >= 1.0:
                    fps = frame_counter / (now_perf - last_fps_ts)
                    self.metrics.latest_ai["fps"] = round(fps, 1)
                    frame_counter = 0
                    last_fps_ts = now_perf

                self.metrics.latest_ai.update(
                    {
                        "source_mode": res.source_mode,
                        "persons": res.persons,
                        "intrusion": res.intrusion,
                        "thermal_alert": res.thermal_alert,
                        "zone_status": res.zone_status,
                        "frame_seq": res.seq,
                        "env_temp_c": res.env_temp_c,
                        "env_humidity_pct": res.env_humidity_pct,
                        "detections": res.detections,
                    }
                )
                self.metrics.latest_frames_b64["edge"] = {
                    "seq": res.seq,
                    "ts": round(res.timestamp, 3),
                    "b64": res.annotated_jpeg_b64,
                    "e2e_ms": 0.0,
                }

                # Ensure QUIC client auto-recovers via 0-RTT if ever terminated
                if not self.quic_client._connected:
                    try:
                        await self.quic_client.connect(use_zero_rtt=True)
                    except Exception:
                        pass

                now_ms = time.time() * 1000.0

                # 1. Heavy Video Snapshot Frame (~12-20 KB, every 2nd tick = 2 Hz)
                #    Sent FIRST in tick so under TCP loss it creates realistic Head-of-Line Blocking
                #    for the urgent Telemetry & Alert messages queued right behind it!
                if self._seq % 2 == 0:
                    frame_payload = json.dumps(
                        {
                            "seq": res.seq,
                            "send_ts_ms": now_ms,
                            "zone_status": res.zone_status,
                            "intrusion": res.intrusion,
                            "frame_b64": res.annotated_jpeg_b64,
                        }
                    ).encode("utf-8")
                    await asyncio.gather(
                        self.quic_client.publish("aiot/frame/snapshot", frame_payload, "frame", qos=0),
                        self.tcp_client.publish("aiot/frame/snapshot", frame_payload, "frame", qos=0),
                    )

                # 2. Periodic Sensor & Edge Telemetry (~260 B, 4 Hz, QoS 1)
                telemetry_payload = json.dumps(
                    {
                        "seq": self._seq,
                        "send_ts_ms": time.time() * 1000.0,
                        "temp_c": res.env_temp_c,
                        "humidity_pct": res.env_humidity_pct,
                        "persons": res.persons,
                        "zone_status": res.zone_status,
                    }
                ).encode("utf-8")
                await asyncio.gather(
                    self.quic_client.publish("aiot/telemetry/env", telemetry_payload, "telemetry", qos=1),
                    self.tcp_client.publish("aiot/telemetry/env", telemetry_payload, "telemetry", qos=1),
                )

                # 3. High-Priority Edge AI Alert (~220 B, QoS 1) when anomaly occurs or heartbeat every 2.5s
                now_sec = time.time()
                if (res.intrusion or res.thermal_alert) or (now_sec - last_alert_ts >= 2.5):
                    last_alert_ts = now_sec
                    alert_type = "THERMAL_ALERT" if res.thermal_alert else (
                        "INTRUSION_ALERT" if res.intrusion else "HEARTBEAT_CHECK"
                    )
                    alert_payload = json.dumps(
                        {
                            "seq": self._seq,
                            "send_ts_ms": time.time() * 1000.0,
                            "alert_type": alert_type,
                            "persons": res.persons,
                            "temp_c": res.env_temp_c,
                            "severity": "CRITICAL" if alert_type != "HEARTBEAT_CHECK" else "NORMAL",
                        }
                    ).encode("utf-8")
                    await asyncio.gather(
                        self.quic_client.publish("aiot/alert/intrusion", alert_payload, "alert", qos=1),
                        self.tcp_client.publish("aiot/alert/intrusion", alert_payload, "alert", qos=1),
                    )

                elapsed = time.perf_counter() - tick_start
                await asyncio.sleep(max(0.05, 0.25 - elapsed))
        except asyncio.CancelledError:
            pass

    async def trigger_handover(self) -> Dict[str, Any]:
        """Simulate live Wi-Fi <-> 4G/5G network interface switch on BOTH protocols simultaneously."""
        self.metrics.add_marker("Wi-Fi↔4G 切網", kind="handover")
        self.metrics.log_event(
            "netem",
            "warn",
            "HANDOVER_TRIGGER",
            "觸發移動網路切換 (Wi-Fi -> 4G/5G)：QUIC 執行 RFC 9000 連線遷移；TCP 4-Tuple 斷裂重連",
        )
        # QUIC migrates smoothly to a new local UDP socket & rotates CID; TCP connection resets (RST)
        quic_res = await self.quic_client.migrate_connection()
        tcp_reset_count = self.netem.tcp_proxy.force_reset_all(log=True)

        # Immediately fire a high-priority probe alert right after handover to prove QUIC zero-outage!
        probe_payload = json.dumps(
            {
                "seq": self._seq + 1,
                "send_ts_ms": time.time() * 1000.0,
                "alert_type": "POST_HANDOVER_PROBE",
                "severity": "CRITICAL",
            }
        ).encode("utf-8")
        await self.quic_client.publish("aiot/alert/intrusion", probe_payload, "alert", qos=1)
        asyncio.create_task(self.tcp_client.ensure_connected())

        return {
            "quic_migration": quic_res,
            "tcp_connections_reset": tcp_reset_count,
        }

    async def run_reconnect_benchmark(self) -> Dict[str, Any]:
        """Measure back-to-back TCP+TLS, QUIC 1-RTT, and QUIC 0-RTT handshake under current RTT/Loss."""
        self._paused_for_bench = True
        self.metrics.add_marker("0-RTT 握手實測", kind="bench")
        self.metrics.log_event(
            "system",
            "info",
            "BENCH_HANDSHAKE",
            f"開始實測握手延遲 (目前 RTT={self.metrics.profile.base_rtt_ms:.0f}ms, "
            f"Loss={self.metrics.profile.loss_rate * 100:.0f}%)：TCP+TLS vs QUIC 1-RTT vs QUIC 0-RTT",
        )
        results: Dict[str, Any] = {}
        try:
            # 1. TCP + TLS 1.3 + MQTT CONNECT
            results["tcp_tls"] = await self.tcp_client.connect()
            # 2. QUIC 1-RTT Full Handshake + MQTT CONNECT (also refreshes session ticket)
            results["quic_1rtt"] = await self.quic_client.connect(use_zero_rtt=False)
            await asyncio.sleep(max(0.12, (self.metrics.profile.base_rtt_ms * 2.5) / 1000.0))
            # 3. QUIC 0-RTT Early Data + MQTT CONNECT
            results["quic_0rtt"] = await self.quic_client.connect(use_zero_rtt=True)
        finally:
            self._paused_for_bench = False
        return results

    async def _ws_broadcast_loop(self) -> None:
        try:
            while self._running:
                if self._ws_clients:
                    payload = json.dumps(self.metrics.snapshot(include_frames=True), ensure_ascii=False)
                    dead = []
                    for ws in list(self._ws_clients):
                        try:
                            await ws.send_text(payload)
                        except Exception:
                            dead.append(ws)
                    for ws in dead:
                        self._ws_clients.discard(ws)
                await asyncio.sleep(0.25)
        except asyncio.CancelledError:
            pass


runtime = PlatformRuntime()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await runtime.start()
    try:
        yield
    finally:
        await runtime.stop()


app = FastAPI(
    title="MQTT over QUIC × Edge AIoT 弱網監控與效能分析平台",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(WEB_DIR / "index.html")


@app.get("/favicon.ico")
async def favicon() -> PlainTextResponse:
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32">'
        '<rect width="32" height="32" rx="7" fill="#0f172a"/>'
        '<path d="M7 21 L13 11 L19 18 L25 9" stroke="#0d9488" stroke-width="3" fill="none" stroke-linecap="round" stroke-linejoin="round"/>'
        '<circle cx="25" cy="9" r="2.5" fill="#d97706"/>'
        '</svg>'
    )
    return PlainTextResponse(svg, media_type="image/svg+xml")


@app.get("/api/snapshot")
async def get_snapshot() -> JSONResponse:
    return JSONResponse(runtime.metrics.snapshot(include_frames=True))


@app.post("/api/netem")
async def update_netem(req: NetemUpdateRequest) -> JSONResponse:
    p = runtime.netem.apply_profile(
        base_rtt_ms=req.base_rtt_ms,
        jitter_ms=req.jitter_ms,
        loss_rate=req.loss_rate,
        burst_mode=req.burst_mode,
        quic_multistream=req.quic_multistream,
        preset_name=req.preset_name,
    )
    return JSONResponse(
        {
            "ok": True,
            "profile": {
                "base_rtt_ms": p.base_rtt_ms,
                "jitter_ms": p.jitter_ms,
                "loss_rate": p.loss_rate,
                "burst_mode": p.burst_mode,
                "quic_multistream": p.quic_multistream,
                "preset_name": p.preset_name,
            },
        }
    )


@app.post("/api/actions/handover")
async def action_handover() -> JSONResponse:
    res = await runtime.trigger_handover()
    return JSONResponse({"ok": True, **res})


@app.post("/api/actions/reconnect-bench")
async def action_reconnect_bench() -> JSONResponse:
    res = await runtime.run_reconnect_benchmark()
    return JSONResponse({"ok": True, "results": res})


@app.post("/api/actions/trigger-anomaly")
async def action_trigger_anomaly() -> JSONResponse:
    runtime.vision.trigger_simulated_anomaly()
    runtime.metrics.add_marker("AI 入侵/過熱事件", kind="alert")
    runtime.metrics.log_event("ai", "alert", "ANOMALY_INJECTED", "觸發模擬廠區禁區入侵與設備過熱告警事件")
    return JSONResponse({"ok": True})


@app.post("/api/actions/source")
async def action_source_mode(req: SourceModeRequest) -> JSONResponse:
    actual = runtime.vision.set_source_mode(req.mode)
    runtime.metrics.log_event("ai", "info", "VIDEO_SOURCE", f"Edge AI 影像來源切換為：{actual}")
    return JSONResponse({"ok": True, "source_mode": actual})


@app.post("/api/edge/browser-frame")
async def upload_browser_frame(file: UploadFile = File(...)) -> JSONResponse:
    data = await file.read()
    ok = runtime.vision.push_browser_frame_jpeg(data)
    return JSONResponse({"ok": ok})


@app.post("/api/actions/reset")
async def action_reset() -> JSONResponse:
    runtime.metrics.reset_stats()
    return JSONResponse({"ok": True})


@app.get("/api/export/csv")
async def export_csv() -> PlainTextResponse:
    csv_text = runtime.metrics.export_csv()
    return PlainTextResponse(
        csv_text,
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": "attachment; filename=mqtt_quic_vs_tcp_benchmark.csv"},
    )


@app.get("/api/export/json")
async def export_json() -> PlainTextResponse:
    json_text = runtime.metrics.export_json()
    return PlainTextResponse(
        json_text,
        media_type="application/json; charset=utf-8",
        headers={"Content-Disposition": "attachment; filename=mqtt_quic_vs_tcp_report.json"},
    )


@app.websocket("/ws/telemetry")
async def ws_telemetry(websocket: WebSocket) -> None:
    await websocket.accept()
    runtime._ws_clients.add(websocket)
    try:
        # Send immediate initial state
        await websocket.send_text(json.dumps(runtime.metrics.snapshot(include_frames=True), ensure_ascii=False))
        while True:
            # Keep alive / accept optional client ping
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        runtime._ws_clients.discard(websocket)


if WEB_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(WEB_DIR)), name="static")
