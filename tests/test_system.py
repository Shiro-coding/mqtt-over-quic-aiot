"""End-to-end automated test suite verifying MQTT codec, Dual Broker, QUIC 0-RTT,
RFC 9000 Connection Migration, Impairment Proxy, and Edge AI Vision pipeline.
"""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path

from src.broker.dual_broker import DualTransportMqttBroker
from src.edge.ai_vision import EdgeAIVisionEngine
from src.edge.edge_clients import EdgeMqttQuicClient, EdgeMqttTcpClient
from src.metrics.collector import MetricsCollector
from src.netem.impairment_proxy import NetworkImpairmentManager
from src.protocol.mqtt_codec import (
    ConnackPacket,
    ConnectPacket,
    MQTTStreamDecoder,
    PubackPacket,
    PublishPacket,
    SubscribePacket,
    encode_packet,
    topic_matches,
)


def test_mqtt_codec_and_wildcards() -> None:
    decoder = MQTTStreamDecoder()
    packets_in = [
        ConnectPacket(client_id="node-01", keep_alive=30, will_topic="aiot/system/lwt", will_payload=b"bye"),
        ConnackPacket(session_present=False, return_code=0),
        PublishPacket(topic="aiot/alert/intrusion", payload=b'{"seq":42}', qos=1, packet_id=7),
        PubackPacket(packet_id=7),
        SubscribePacket(packet_id=8, topics=[("aiot/#", 1), ("aiot/+/env", 0)]),
    ]
    wire = b"".join(encode_packet(p) for p in packets_in)
    # Feed byte-by-byte to verify incremental stream framing
    decoded = []
    for i in range(0, len(wire), 3):
        decoded.extend(decoder.feed(wire[i : i + 3]))

    assert len(decoded) == len(packets_in), f"Expected {len(packets_in)} packets, got {len(decoded)}"
    assert isinstance(decoded[0], ConnectPacket) and decoded[0].client_id == "node-01"
    assert isinstance(decoded[2], PublishPacket) and decoded[2].packet_id == 7 and decoded[2].payload == b'{"seq":42}'
    assert topic_matches("aiot/#", "aiot/alert/intrusion")
    assert topic_matches("aiot/+/env", "aiot/telemetry/env")
    assert not topic_matches("aiot/+/env", "aiot/alert/intrusion")
    print("[PASS] test_mqtt_codec_and_wildcards")


def test_edge_ai_vision_engine() -> None:
    engine = EdgeAIVisionEngine(width=480, height=270)
    engine.trigger_simulated_anomaly()
    res = engine.process_next_frame()
    assert res.seq == 1
    assert res.jpeg_bytes > 1000
    assert res.intrusion or res.thermal_alert
    assert res.zone_status in ("INTRUSION", "THERMAL_ALERT")
    print(f"[PASS] test_edge_ai_vision_engine (status={res.zone_status}, jpeg={res.jpeg_bytes}B, dets={len(res.detections)})")


async def test_dual_broker_quic_0rtt_and_migration() -> None:
    metrics = MetricsCollector()
    cert_dir = Path("/tmp/mqtt_quic_test_certs")
    broker = DualTransportMqttBroker(metrics, cert_dir, tcp_port=19983, quic_port=15667)
    netem = NetworkImpairmentManager(
        metrics,
        quic_listen_port=25667,
        quic_target_port=15667,
        tcp_listen_port=29983,
        tcp_target_port=19983,
    )
    await broker.start()
    await netem.start()
    netem.apply_profile(base_rtt_ms=30.0, jitter_ms=0.0, loss_rate=0.0)

    qc = EdgeMqttQuicClient(metrics, port=25667, client_id="test-quic")
    tc = EdgeMqttTcpClient(metrics, port=29983, client_id="test-tcp")

    try:
        r_tcp = await tc.connect()
        r_q1 = await qc.connect(use_zero_rtt=False)
        await asyncio.sleep(0.15)
        r_q0 = await qc.connect(use_zero_rtt=True)

        assert r_q0["early_data_accepted"] is True, "QUIC 0-RTT early data should be accepted"
        assert r_q0["handshake_ms"] < r_tcp["handshake_ms"], "QUIC 0-RTT should be faster than TCP+TLS"

        # Publish before migration
        p1 = json.dumps({"seq": 1, "send_ts_ms": time.time() * 1000.0}).encode()
        assert await qc.publish("aiot/alert/test", p1, "alert", qos=1)
        assert await tc.publish("aiot/alert/test", p1, "alert", qos=1)
        await asyncio.sleep(0.12)

        # Execute genuine RFC 9000 Connection Migration
        mig = await qc.migrate_connection()
        assert mig["ok"] is True and mig["old_addr"] != mig["new_addr"]
        p2 = json.dumps({"seq": 2, "send_ts_ms": time.time() * 1000.0}).encode()
        assert await qc.publish("aiot/alert/test", p2, "alert", qos=1)
        await asyncio.sleep(0.18)

        assert metrics.conn_state["quic"]["migrations"] == 1, (
            f"Expected exactly 1 QUIC migration, got {metrics.conn_state['quic']['migrations']}"
        )
        assert metrics.recv_counts["quic"]["alert"] == 2
        assert metrics.recv_counts["tcp"]["alert"] == 1

        # Verify TCP RST handover forces reconnect while QUIC stays connected
        netem.tcp_proxy.force_reset_all(log=True)
        await asyncio.sleep(0.1)
        await tc.ensure_connected()
        await asyncio.sleep(0.25)
        assert tc._connected is True
        assert metrics.conn_state["tcp"]["disconnects"] >= 1

        print(
            f"[PASS] test_dual_broker_quic_0rtt_and_migration "
            f"(TCP={r_tcp['handshake_ms']}ms, Q1={r_q1['handshake_ms']}ms, Q0={r_q0['handshake_ms']}ms, "
            f"migrations={metrics.conn_state['quic']['migrations']})"
        )
    finally:
        await qc.close()
        await tc.close()
        await netem.stop()
        await broker.stop()


def main() -> None:
    test_mqtt_codec_and_wildcards()
    test_edge_ai_vision_engine()
    asyncio.run(test_dual_broker_quic_0rtt_and_migration())
    print("\nALL TESTS PASSED.")


if __name__ == "__main__":
    main()
