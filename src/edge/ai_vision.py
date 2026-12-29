"""Edge AIoT Computer Vision Engine using OpenCV.

Supports three seamless video sources:
  1. 'synthetic': Realistic smart-factory surveillance scene with moving personnel,
     restricted danger zone intrusion events, and thermal anomalies — processed by
     the EXACT SAME real OpenCV computer vision pipeline.
  2. 'browser': Real-time frames streamed from the user's laptop webcam via the
     dashboard UI (works even when the backend runs remotely or in a VM).
  3. 'webcam': Local OpenCV cv2.VideoCapture(0) when running directly on a laptop.
"""

from __future__ import annotations

import base64
import math
import random
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

import cv2
import numpy as np


@dataclass
class Detection:
    label: str
    confidence: float
    bbox: Tuple[int, int, int, int]  # x, y, w, h
    in_danger_zone: bool = False


@dataclass
class VisionResult:
    seq: int
    timestamp: float
    source_mode: str
    persons: int
    intrusion: bool
    thermal_alert: bool
    zone_status: str  # "SAFE" | "INTRUSION" | "THERMAL_ALERT"
    detections: List[Dict[str, Any]]
    annotated_jpeg_b64: str
    jpeg_bytes: int
    env_temp_c: float
    env_humidity_pct: float


class _MovingAgent:
    def __init__(self, width: int, height: int, agent_id: int) -> None:
        self.agent_id = agent_id
        self.w = width
        self.h = height
        self.x = random.uniform(50, width - 80)
        self.y = random.uniform(70, height - 70)
        angle = random.uniform(0, math.tau)
        speed = random.uniform(2.4, 4.2)
        self.vx = math.cos(angle) * speed
        self.vy = math.sin(angle) * speed
        self.phase = random.uniform(0, math.tau)

    def step(self) -> None:
        self.phase += 0.22
        self.x += self.vx
        self.y += self.vy
        if self.x < 35 or self.x > self.w - 35:
            self.vx *= -1
            self.x = max(35, min(self.w - 35, self.x))
        if self.y < 55 or self.y > self.h - 45:
            self.vy *= -1
            self.y = max(55, min(self.h - 45, self.y))


class EdgeAIVisionEngine:
    """Real-time OpenCV motion, restricted-zone intrusion & thermal anomaly detector."""

    def __init__(self, width: int = 480, height: int = 270) -> None:
        self.width = width
        self.height = height
        self.source_mode = "synthetic"  # "synthetic" | "browser" | "webcam"
        self._seq = 0
        self._bg_sub = cv2.createBackgroundSubtractorMOG2(
            history=120, varThreshold=36, detectShadows=False
        )
        # Restricted danger zone (right-lower quadrant of smart factory floor)
        self.danger_zone = (int(width * 0.56), int(height * 0.30), int(width * 0.94), int(height * 0.88))

        self._agents = [_MovingAgent(width, height, i) for i in range(3)]
        self._thermal_countdown = 0
        self._thermal_pos = (int(width * 0.76), int(height * 0.58))

        self._browser_frame: Optional[np.ndarray] = None
        self._browser_frame_ts: float = 0.0
        self._cap: Optional[cv2.VideoCapture] = None

        # Warm up MOG2 background model with empty floor background
        bg = self._render_factory_background()
        for _ in range(15):
            self._bg_sub.apply(bg)

    def set_source_mode(self, mode: str) -> str:
        if mode not in ("synthetic", "browser", "webcam"):
            return self.source_mode
        if mode == "webcam":
            cap = cv2.VideoCapture(0)
            if cap.isOpened():
                self._cap = cap
                self.source_mode = "webcam"
                self._bg_sub = cv2.createBackgroundSubtractorMOG2(history=90, varThreshold=40, detectShadows=False)
                return self.source_mode
            cap.release()
            # Graceful fallback if no hardware webcam exists
            self.source_mode = "synthetic"
            return self.source_mode
        if self._cap is not None:
            self._cap.release()
            self._cap = None
        if mode != self.source_mode:
            self._bg_sub = cv2.createBackgroundSubtractorMOG2(history=90, varThreshold=36, detectShadows=False)
            if mode == "synthetic":
                bg = self._render_factory_background()
                for _ in range(12):
                    self._bg_sub.apply(bg)
        self.source_mode = mode
        return self.source_mode

    def push_browser_frame_jpeg(self, jpeg_bytes: bytes) -> bool:
        arr = np.frombuffer(jpeg_bytes, dtype=np.uint8)
        img = cv2.imdecode(arr, cv2.IMREAD_COLOR)
        if img is None:
            return False
        self._browser_frame = cv2.resize(img, (self.width, self.height))
        self._browser_frame_ts = time.time()
        return True

    def trigger_simulated_anomaly(self) -> None:
        """Force an immediate intrusion + thermal spike for live classroom Demo."""
        if self._agents:
            x1, y1, x2, y2 = self.danger_zone
            self._agents[0].x = (x1 + x2) / 2.0
            self._agents[0].y = (y1 + y2) / 2.0
        self._thermal_countdown = 18

    def _render_factory_background(self) -> np.ndarray:
        frame = np.full((self.height, self.width, 3), (30, 35, 42), dtype=np.uint8)
        # Subtle industrial concrete floor tiles
        for x in range(0, self.width, 40):
            cv2.line(frame, (x, 38), (x, self.height), (38, 44, 52), 1)
        for y in range(38, self.height, 40):
            cv2.line(frame, (0, y), (self.width, y), (38, 44, 52), 1)

        # Industrial robotic arm bay / machinery blocks on left & top
        cv2.rectangle(frame, (18, 52), (112, 118), (52, 60, 70), -1)
        cv2.rectangle(frame, (18, 52), (112, 118), (78, 88, 100), 1)
        cv2.putText(frame, "CNC-A1", (32, 90), cv2.FONT_HERSHEY_SIMPLEX, 0.48, (150, 165, 180), 1, cv2.LINE_AA)

        cv2.rectangle(frame, (18, 152), (112, 224), (52, 60, 70), -1)
        cv2.rectangle(frame, (18, 152), (112, 224), (78, 88, 100), 1)
        cv2.putText(frame, "AGV-DOCK", (26, 194), cv2.FONT_HERSHEY_SIMPLEX, 0.44, (150, 165, 180), 1, cv2.LINE_AA)

        # Restricted High-Voltage / Robotic Zone floor markings
        x1, y1, x2, y2 = self.danger_zone
        overlay = frame.copy()
        cv2.rectangle(overlay, (x1, y1), (x2, y2), (35, 38, 68), -1)
        cv2.addWeighted(overlay, 0.45, frame, 0.55, 0, frame)
        return frame

    def _generate_synthetic_frame(self) -> np.ndarray:
        frame = self._render_factory_background()

        # Draw moving personnel (hard-hat worker silhouettes)
        for idx, ag in enumerate(self._agents):
            ag.step()
            cx, cy = int(ag.x), int(ag.y)
            bob = int(math.sin(ag.phase) * 2)
            # Torso (high-vis vest)
            cv2.rectangle(frame, (cx - 10, cy - 8 + bob), (cx + 10, cy + 16 + bob), (40, 175, 225), -1)
            # Legs
            cv2.rectangle(frame, (cx - 8, cy + 16 + bob), (cx - 2, cy + 28), (90, 98, 110), -1)
            cv2.rectangle(frame, (cx + 2, cy + 16 + bob), (cx + 8, cy + 28), (90, 98, 110), -1)
            # Helmet / Head
            helmet_col = (55, 215, 250) if idx % 2 == 0 else (230, 235, 240)
            cv2.circle(frame, (cx, cy - 15 + bob), 8, helmet_col, -1)

        # Occasional thermal overheating flare in machinery zone
        if self._thermal_countdown <= 0 and random.random() < 0.025:
            self._thermal_countdown = random.randint(10, 18)
        if self._thermal_countdown > 0:
            self._thermal_countdown -= 1
            tx, ty = self._thermal_pos
            radius = 12 + int(math.sin(self._seq * 0.7) * 3)
            cv2.circle(frame, (tx, ty), radius + 6, (15, 95, 255), -1)
            cv2.circle(frame, (tx, ty), radius, (25, 195, 255), -1)
            cv2.circle(frame, (tx, ty), max(4, radius // 2), (210, 245, 255), -1)

        return frame

    def _capture_raw_frame(self) -> Tuple[np.ndarray, str]:
        if self.source_mode == "browser" and self._browser_frame is not None:
            if time.time() - self._browser_frame_ts < 5.0:
                return self._browser_frame.copy(), "browser"
        if self.source_mode == "webcam" and self._cap is not None and self._cap.isOpened():
            ok, img = self._cap.read()
            if ok and img is not None:
                return cv2.resize(img, (self.width, self.height)), "webcam"
        return self._generate_synthetic_frame(), "synthetic"

    def process_next_frame(self) -> VisionResult:
        """Capture frame, run real OpenCV motion + zone-intrusion + thermal AI, return annotated result."""
        self._seq += 1
        now = time.time()
        raw, actual_mode = self._capture_raw_frame()
        annotated = raw.copy()

        # 1. OpenCV MOG2 foreground segmentation -> moving objects / personnel
        fg_mask = self._bg_sub.apply(raw)
        kernel = cv2.getStructuringElement(cv2.MORPH_ELLIPSE, (5, 5))
        fg_mask = cv2.morphologyEx(fg_mask, cv2.MORPH_OPEN, kernel)
        fg_mask = cv2.dilate(fg_mask, kernel, iterations=2)
        contours, _ = cv2.findContours(fg_mask, cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_SIMPLE)

        x1, y1, x2, y2 = self.danger_zone
        detections: List[Detection] = []
        intrusion = False

        for cnt in contours:
            area = cv2.contourArea(cnt)
            if area < 420 or area > 42000:
                continue
            bx, by, bw, bh = cv2.boundingRect(cnt)
            cx, cy = bx + bw // 2, by + bh // 2
            in_zone = (x1 <= cx <= x2) and (y1 <= cy <= y2)
            conf = min(0.99, round(0.76 + min(area, 4000) / 18000.0, 2))
            if in_zone:
                intrusion = True
            detections.append(
                Detection(
                    label="PERSON" if actual_mode == "synthetic" else "OBJECT",
                    confidence=conf,
                    bbox=(bx, by, bw, bh),
                    in_danger_zone=in_zone,
                )
            )

        # 2. OpenCV HSV Thermal / Fire Hotspot Detection
        hsv = cv2.cvtColor(raw, cv2.COLOR_BGR2HSV)
        lower_hot = np.array([5, 170, 210])
        upper_hot = np.array([32, 255, 255])
        hot_mask = cv2.inRange(hsv, lower_hot, upper_hot)
        hot_contours, _ = cv2.findContours(hot_mask, cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_SIMPLE)
        thermal_alert = False
        for hcnt in hot_contours:
            if cv2.contourArea(hcnt) >= 240:
                thermal_alert = True
                hx, hy, hw, hh = cv2.boundingRect(hcnt)
                detections.append(
                    Detection(
                        label="THERMAL_HOTSPOT",
                        confidence=0.94,
                        bbox=(hx, hy, hw, hh),
                        in_danger_zone=True,
                    )
                )

        # 3. Draw industrial AI HUD overlay
        zone_color = (56, 68, 240) if (intrusion or thermal_alert) else (120, 195, 85)
        cv2.rectangle(annotated, (x1, y1), (x2, y2), zone_color, 2)
        cv2.putText(
            annotated,
            "RESTRICTED ZONE" + (" [ALERT]" if intrusion else " [SAFE]"),
            (x1 + 6, y1 + 16),
            cv2.FONT_HERSHEY_SIMPLEX,
            0.44,
            zone_color,
            1,
            cv2.LINE_AA,
        )

        for det in detections:
            bx, by, bw, bh = det.bbox
            if det.label == "THERMAL_HOTSPOT":
                color = (30, 145, 255)
            elif det.in_danger_zone:
                color = (60, 70, 245)
            else:
                color = (110, 210, 120)
            cv2.rectangle(annotated, (bx, by), (bx + bw, by + bh), color, 2)
            tag = f"{det.label} {int(det.confidence * 100)}%"
            cv2.rectangle(annotated, (bx, max(0, by - 16)), (bx + len(tag) * 7 + 6, by), color, -1)
            cv2.putText(
                annotated,
                tag,
                (bx + 3, max(12, by - 4)),
                cv2.FONT_HERSHEY_SIMPLEX,
                0.38,
                (15, 18, 22),
                1,
                cv2.LINE_AA,
            )

        # Top telemetry bar burned into frame so QUIC vs TCP frame lag is visually unmistakable!
        cv2.rectangle(annotated, (0, 0), (self.width, 28), (18, 22, 28), -1)
        ts_str = time.strftime("%H:%M:%S", time.localtime(now)) + f".{int((now % 1) * 100):02d}"
        hud = f"CAM-01 ({actual_mode.upper()})  FRAME #{self._seq:04d}  {ts_str}"
        cv2.putText(annotated, hud, (8, 19), cv2.FONT_HERSHEY_SIMPLEX, 0.45, (235, 240, 245), 1, cv2.LINE_AA)

        zone_status = "THERMAL_ALERT" if thermal_alert else ("INTRUSION" if intrusion else "SAFE")
        status_col = (55, 70, 245) if zone_status != "SAFE" else (100, 215, 130)
        cv2.putText(
            annotated,
            zone_status,
            (self.width - 120, 19),
            cv2.FONT_HERSHEY_SIMPLEX,
            0.46,
            status_col,
            1,
            cv2.LINE_AA,
        )

        ok, jpg = cv2.imencode(".jpg", annotated, [int(cv2.IMWRITE_JPEG_QUALITY), 68])
        jpg_bytes = jpg.tobytes() if ok else b""
        b64 = base64.b64encode(jpg_bytes).decode("ascii")

        person_count = sum(1 for d in detections if d.label != "THERMAL_HOTSPOT")
        base_temp = 26.2 + math.sin(self._seq * 0.08) * 0.7 + (19.5 if thermal_alert else 0.0)
        humidity = 54.0 + math.cos(self._seq * 0.05) * 2.1

        return VisionResult(
            seq=self._seq,
            timestamp=now,
            source_mode=actual_mode,
            persons=person_count,
            intrusion=intrusion,
            thermal_alert=thermal_alert,
            zone_status=zone_status,
            detections=[
                {
                    "label": d.label,
                    "confidence": d.confidence,
                    "bbox": list(d.bbox),
                    "in_danger_zone": d.in_danger_zone,
                }
                for d in detections
            ],
            annotated_jpeg_b64=b64,
            jpeg_bytes=len(jpg_bytes),
            env_temp_c=round(base_temp, 1),
            env_humidity_pct=round(humidity, 1),
        )
