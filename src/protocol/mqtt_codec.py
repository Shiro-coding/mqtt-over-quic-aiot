"""OASIS MQTT 3.1.1 binary wire-protocol encoder/decoder.

Supports CONNECT, CONNACK, PUBLISH (QoS 0/1), PUBACK, SUBSCRIBE, SUBACK,
PINGREQ, PINGRESP, DISCONNECT, and topic wildcard matching (+, #).
Used identically by both MQTT-over-TCP+TLS and MQTT-over-QUIC transports.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from enum import IntEnum
from typing import List, Optional, Tuple


class PacketType(IntEnum):
    CONNECT = 1
    CONNACK = 2
    PUBLISH = 3
    PUBACK = 4
    SUBSCRIBE = 8
    SUBACK = 9
    PINGREQ = 12
    PINGRESP = 13
    DISCONNECT = 14


def encode_remaining_length(length: int) -> bytes:
    """Encode MQTT variable-byte remaining length (1 to 4 bytes)."""
    if length < 0 or length > 268_435_455:
        raise ValueError(f"Invalid MQTT remaining length: {length}")
    out = bytearray()
    while True:
        byte = length % 128
        length //= 128
        if length > 0:
            byte |= 0x80
        out.append(byte)
        if length == 0:
            break
    return bytes(out)


def decode_remaining_length(buf: bytes | bytearray, offset: int = 1) -> Optional[Tuple[int, int]]:
    """Decode remaining length from buffer starting at offset.

    Returns (remaining_length, next_offset) or None if buffer is incomplete.
    """
    multiplier = 1
    value = 0
    pos = offset
    while True:
        if pos >= len(buf):
            return None
        encoded_byte = buf[pos]
        pos += 1
        value += (encoded_byte & 0x7F) * multiplier
        if multiplier > 128 * 128 * 128:
            raise ValueError("Malformed MQTT remaining length")
        if (encoded_byte & 0x80) == 0:
            break
        multiplier *= 128
    return value, pos


def _encode_str(s: str) -> bytes:
    raw = s.encode("utf-8")
    return struct.pack("!H", len(raw)) + raw


def _decode_str(buf: bytes, offset: int) -> Tuple[str, int]:
    if offset + 2 > len(buf):
        raise ValueError("Truncated MQTT string length")
    (slen,) = struct.unpack("!H", buf[offset : offset + 2])
    end = offset + 2 + slen
    if end > len(buf):
        raise ValueError("Truncated MQTT string payload")
    return buf[offset + 2 : end].decode("utf-8"), end


@dataclass
class ConnectPacket:
    client_id: str
    keep_alive: int = 60
    clean_session: bool = True
    will_topic: Optional[str] = None
    will_payload: Optional[bytes] = None
    will_qos: int = 0
    will_retain: bool = False


@dataclass
class ConnackPacket:
    session_present: bool = False
    return_code: int = 0


@dataclass
class PublishPacket:
    topic: str
    payload: bytes
    qos: int = 0
    packet_id: Optional[int] = None
    dup: bool = False
    retain: bool = False


@dataclass
class PubackPacket:
    packet_id: int


@dataclass
class SubscribePacket:
    packet_id: int
    topics: List[Tuple[str, int]]


@dataclass
class SubackPacket:
    packet_id: int
    return_codes: List[int]


@dataclass
class PingreqPacket:
    pass


@dataclass
class PingrespPacket:
    pass


@dataclass
class DisconnectPacket:
    pass


MQTTPacket = (
    ConnectPacket
    | ConnackPacket
    | PublishPacket
    | PubackPacket
    | SubscribePacket
    | SubackPacket
    | PingreqPacket
    | PingrespPacket
    | DisconnectPacket
)


def encode_packet(pkt: MQTTPacket) -> bytes:
    """Serialize an MQTTPacket into wire bytes."""
    if isinstance(pkt, ConnectPacket):
        var_header = bytearray()
        var_header.extend(_encode_str("MQTT"))
        var_header.append(4)  # MQTT 3.1.1 protocol level
        flags = 0
        if pkt.clean_session:
            flags |= 0x02
        if pkt.will_topic is not None:
            flags |= 0x04
            flags |= (pkt.will_qos & 0x03) << 3
            if pkt.will_retain:
                flags |= 0x20
        var_header.append(flags)
        var_header.extend(struct.pack("!H", pkt.keep_alive))

        payload = bytearray()
        payload.extend(_encode_str(pkt.client_id))
        if pkt.will_topic is not None:
            payload.extend(_encode_str(pkt.will_topic))
            wp = pkt.will_payload or b""
            payload.extend(struct.pack("!H", len(wp)) + wp)

        body = bytes(var_header + payload)
        return bytes([(PacketType.CONNECT << 4)]) + encode_remaining_length(len(body)) + body

    if isinstance(pkt, ConnackPacket):
        flags = 0x01 if pkt.session_present else 0x00
        return bytes([(PacketType.CONNACK << 4), 2, flags, pkt.return_code])

    if isinstance(pkt, PublishPacket):
        header_flags = (int(pkt.dup) << 3) | ((pkt.qos & 0x03) << 1) | int(pkt.retain)
        body = bytearray()
        body.extend(_encode_str(pkt.topic))
        if pkt.qos > 0:
            if pkt.packet_id is None:
                raise ValueError("QoS > 0 PUBLISH requires packet_id")
            body.extend(struct.pack("!H", pkt.packet_id))
        body.extend(pkt.payload)
        return bytes([(PacketType.PUBLISH << 4) | header_flags]) + encode_remaining_length(len(body)) + bytes(body)

    if isinstance(pkt, PubackPacket):
        return bytes([(PacketType.PUBACK << 4), 2]) + struct.pack("!H", pkt.packet_id)

    if isinstance(pkt, SubscribePacket):
        body = bytearray(struct.pack("!H", pkt.packet_id))
        for topic_filter, qos in pkt.topics:
            body.extend(_encode_str(topic_filter))
            body.append(qos & 0x03)
        return bytes([(PacketType.SUBSCRIBE << 4) | 0x02]) + encode_remaining_length(len(body)) + bytes(body)

    if isinstance(pkt, SubackPacket):
        body = struct.pack("!H", pkt.packet_id) + bytes(pkt.return_codes)
        return bytes([(PacketType.SUBACK << 4)]) + encode_remaining_length(len(body)) + body

    if isinstance(pkt, PingreqPacket):
        return bytes([(PacketType.PINGREQ << 4), 0])

    if isinstance(pkt, PingrespPacket):
        return bytes([(PacketType.PINGRESP << 4), 0])

    if isinstance(pkt, DisconnectPacket):
        return bytes([(PacketType.DISCONNECT << 4), 0])

    raise TypeError(f"Unsupported MQTT packet: {type(pkt)}")


class MQTTStreamDecoder:
    """Incremental stream parser for MQTT 3.1.1 wire packets."""

    def __init__(self) -> None:
        self._buf = bytearray()

    def feed(self, data: bytes) -> List[MQTTPacket]:
        self._buf.extend(data)
        packets: List[MQTTPacket] = []
        while True:
            if len(self._buf) < 2:
                break
            decoded = decode_remaining_length(self._buf, 1)
            if decoded is None:
                break
            rem_len, body_start = decoded
            total_len = body_start + rem_len
            if len(self._buf) < total_len:
                break
            fixed_header = self._buf[0]
            body = bytes(self._buf[body_start:total_len])
            del self._buf[:total_len]
            packets.append(decode_packet(fixed_header, body))
        return packets


def decode_packet(fixed_header: int, body: bytes) -> MQTTPacket:
    """Decode one complete MQTT packet given fixed header byte and body bytes."""
    ptype = PacketType((fixed_header >> 4) & 0x0F)
    flags = fixed_header & 0x0F

    if ptype == PacketType.CONNECT:
        proto_name, pos = _decode_str(body, 0)
        if proto_name not in ("MQTT", "MQIsdp"):
            raise ValueError(f"Unexpected protocol name: {proto_name}")
        _proto_level = body[pos]
        connect_flags = body[pos + 1]
        (keep_alive,) = struct.unpack("!H", body[pos + 2 : pos + 4])
        pos += 4
        clean_session = bool(connect_flags & 0x02)
        will_flag = bool(connect_flags & 0x04)
        will_qos = (connect_flags >> 3) & 0x03
        will_retain = bool(connect_flags & 0x20)

        client_id, pos = _decode_str(body, pos)
        will_topic = None
        will_payload = None
        if will_flag:
            will_topic, pos = _decode_str(body, pos)
            (wlen,) = struct.unpack("!H", body[pos : pos + 2])
            will_payload = body[pos + 2 : pos + 2 + wlen]
            pos += 2 + wlen
        return ConnectPacket(
            client_id=client_id,
            keep_alive=keep_alive,
            clean_session=clean_session,
            will_topic=will_topic,
            will_payload=will_payload,
            will_qos=will_qos,
            will_retain=will_retain,
        )

    if ptype == PacketType.CONNACK:
        return ConnackPacket(session_present=bool(body[0] & 0x01), return_code=body[1])

    if ptype == PacketType.PUBLISH:
        dup = bool(flags & 0x08)
        qos = (flags >> 1) & 0x03
        retain = bool(flags & 0x01)
        topic, pos = _decode_str(body, 0)
        packet_id = None
        if qos > 0:
            (packet_id,) = struct.unpack("!H", body[pos : pos + 2])
            pos += 2
        payload = body[pos:]
        return PublishPacket(
            topic=topic,
            payload=payload,
            qos=qos,
            packet_id=packet_id,
            dup=dup,
            retain=retain,
        )

    if ptype == PacketType.PUBACK:
        (packet_id,) = struct.unpack("!H", body[0:2])
        return PubackPacket(packet_id=packet_id)

    if ptype == PacketType.SUBSCRIBE:
        (packet_id,) = struct.unpack("!H", body[0:2])
        pos = 2
        topics: List[Tuple[str, int]] = []
        while pos < len(body):
            tfilter, pos = _decode_str(body, pos)
            qos = body[pos]
            pos += 1
            topics.append((tfilter, qos))
        return SubscribePacket(packet_id=packet_id, topics=topics)

    if ptype == PacketType.SUBACK:
        (packet_id,) = struct.unpack("!H", body[0:2])
        return SubackPacket(packet_id=packet_id, return_codes=list(body[2:]))

    if ptype == PacketType.PINGREQ:
        return PingreqPacket()

    if ptype == PacketType.PINGRESP:
        return PingrespPacket()

    if ptype == PacketType.DISCONNECT:
        return DisconnectPacket()

    raise ValueError(f"Unhandled MQTT packet type: {ptype}")


def topic_matches(topic_filter: str, topic_name: str) -> bool:
    """Match an MQTT topic name against a subscription filter supporting + and #."""
    if topic_filter == "#":
        return True
    f_parts = topic_filter.split("/")
    t_parts = topic_name.split("/")
    for idx, f_part in enumerate(f_parts):
        if f_part == "#":
            return True
        if idx >= len(t_parts):
            return False
        if f_part != "+" and f_part != t_parts[idx]:
            return False
    return len(f_parts) == len(t_parts)
