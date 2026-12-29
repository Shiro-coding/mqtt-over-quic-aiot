# MQTT over QUIC × Edge AIoT 弱網傳輸與即時監控分析平台

> **期末專題實作（方案一）**：以 **MQTT 3.1.1** 與 **QUIC (RFC 9000)** 為核心，建構一套可於弱網高丟包、突發衰落與移動網路切換（Wi-Fi ↔ 4G/5G）環境下運作之 Edge AIoT 智慧工安即時監控與雙協議效能實測平台。

---

## 一、系統核心架構與技術亮點

```text
┌────────────────────────────────────────────────────────────────────────────┐
│                        Edge AIoT 邊緣辨識節點                              │
│  [智慧廠區 AI 模擬鏡頭 / 筆電瀏覽器 Webcam]                                │
│         │                                                                  │
│         ▼ OpenCV MOG2 前景偵測 + 禁區入侵判斷 + HSV 熱點異常偵測            │
│  同步產生三類優先級 MQTT 訊息（相同 Seq、相同 Timestamp、相同 Payload）：   │
│   1. aiot/alert/intrusion   (QoS 1, ~220 B)   ─ 緊急告警                   │
│   2. aiot/telemetry/env     (QoS 1, ~260 B)   ─ 溫濕度與人流遙測           │
│   3. aiot/frame/snapshot    (QoS 0, ~14 KB)   ─ AI 標註影像幀              │
└───────────────┬──────────────────────────────────────────┬─────────────────┘
                │                                          │
                ▼ MQTT over QUIC (RFC 9000)                ▼ MQTT over TCP + TLS 1.3
    ┌───────────────────────────┐              ┌───────────────────────────┐
    │ EdgeMqttQuicClient        │              │ EdgeMqttTcpClient         │
    │ • aioquic (UDP + TLS 1.3) │              │ • asyncio TCP + TLS 1.3   │
    │ • Multi-Stream 獨立通道   │              │ • 單一有序位元流          │
    │   (Stream #0/#4/#8/#12+)  │              │   (容易產生 HoL Blocking) │
    │ • TLS 1.3 0-RTT Session   │              │ • 4-Tuple 綁定 IP/Port    │
    │ • RFC 9000 主動連線遷移    │              └─────────────┬─────────────┘
    └─────────────┬─────────────┘                            │
                  ▼ UDP :24567                               ▼ TCP :28883
    ┌──────────────────────────────────────────────────────────────────────┐
    │          跨平台可程式化網路劣化與切網代理層 (Impairment Proxy)        │
    │  • 即時調控 Base RTT、Jitter、隨機/Gilbert-Elliott 突發封包遺失       │
    │  • QUIC UDP Proxy：真實丟棄 UDP 封包 + 每客戶端 Port 對應獨立上游介面 │
    │  • TCP Proxy：單流 MSS 級丟包重傳 HoL 阻塞 + 切網時立即觸發 TCP RST   │
    └─────────────┬──────────────────────────────────────────┬─────────────┘
                  ▼ UDP :14567                               ▼ TCP :18883
    ┌──────────────────────────────────────────────────────────────────────┐
    │             Dual-Transport MQTT Broker (OASIS MQTT 3.1.1)            │
    │  • 自實作二進位 Codec (CONNECT/CONNACK/PUBLISH/PUBACK/SUB/PING/LWT)  │
    │  • TLS 1.3 Session Ticket Store (支援真 0-RTT Early Data 驗證)       │
    │  • 偵測 QUIC CID 保留下之 Peer Address 變更 (PATH_MIGRATION 0ms中斷) │
    └──────────────────────────────────┬───────────────────────────────────┘
                                       ▼ WebSocket (/ws/telemetry)
    ┌──────────────────────────────────────────────────────────────────────┐
    │          即時視覺化監控儀表板 (FastAPI + Zero-CDN HiDPI Canvas)       │
    │  • 弱網滑桿 / 預設情境 / Wi-Fi↔4G 切網鈕 / 0-RTT 握手壓測鈕           │
    │  • QUIC vs. TCP 即時延遲折線圖、HoL 分通道長條圖、雙協議畫面同步對照   │
    │  • Protocol Inspector 即時封包事件紀錄 & CSV / JSON 實驗報表匯出      │
    └──────────────────────────────────────────────────────────────────────┘
```

### 四大核心技術驗證點
1. **消除隊頭阻塞 (Head-of-Line Blocking Mitigation)**：
   將 MQTT 不同主題映射至獨立 QUIC Stream（`Control=Stream 0`、`Alert=Stream 4`、`Telemetry=Stream 8`、每張重載影像幀 `Frame=獨立短生命週期 Stream`）。弱網丟包時，影像幀封包遺失**不會**阻塞緊急告警訊息；前端亦可一鍵關閉 `QUIC Multi-Stream` 進行 A/B 消融對照。
2. **TLS 1.3 0-RTT 快速重連**：
   Broker 內建 `SessionTicketStore`，Client 首次 1-RTT 建連取得 Ticket 後，重連即可在首個封包夾帶 MQTT `CONNECT`（Early Data），大幅縮短弱網／高延遲環境之建連耗時。
3. **無縫移動連線遷移 (RFC 9000 Connection Migration)**：
   點擊「模擬 Wi-Fi ↔ 4G 切網」時，QUIC Client 開啟全新本機 UDP Socket（更換 Ephemeral Port）並輪換 Connection ID，Broker 依 DCID 辨識同一連線並執行路徑驗證，維持 **0 ms MQTT 會話中斷**；同時 TCP Proxy 模擬 IP 變更造成 4-Tuple 斷裂（發送 `RST`），強制 TCP Client 重新執行完整 TCP + TLS 1.3 + MQTT 握手。
4. **OpenCV Edge AI 即時偵測與雙畫面對照**：
   支援內建「智慧廠區 AI 模擬攝影機」與「筆電瀏覽器即時攝影機 (Webcam)」，執行 OpenCV MOG2 動態目標偵測、禁區入侵判斷與 HSV 高溫熱點偵測，並於儀表板並列呈現經由 **QUIC** 與 **TCP+TLS** 送達的即時畫面與延遲落差。

---

## 二、快速啟動指南（Windows / macOS / Linux 通用）

### 1. 安裝環境需求（Python 3.10+）
```bash
python3 -m venv .venv

# macOS / Linux
source .venv/bin/activate

# Windows (PowerShell)
# .venv\Scripts\Activate.ps1

pip install -r requirements.txt
```

### 2. 一鍵啟動系統與儀表板
```bash
python run.py --port 8080
```
啟動後以瀏覽器開啟：`http://127.0.0.1:8080`

> **無網路環境安心保證**：前端儀表板完全採用原生 HTML5 / CSS / HiDPI Canvas 繪製，**零外部 CDN 依賴**，教室投影機即使離線也能完整呈現所有圖表與即時畫面。

### 3. 執行自動化測試與四情境批次實驗（自動產出簡報數據表）
```bash
# 1) 執行核心協議與功能自動化測試
python tests/test_system.py

# 2) 執行 4 大情境標準化效能壓測（自動產生 benchmark_results/report.md 與 summary.json）
python -m src.benchmark.run_experiments
```

### 4. （選用）Linux 核心層 `tc netem` 測試
本專題預設使用跨平台 Python 網路劣化代理層（免 `sudo`、Windows/macOS 皆可跑）。若於 Linux 環境進行進階核心層封包丟棄對照，可使用：
```bash
sudo ./scripts/tc_netem_setup.sh weak     # 套用弱網規則
sudo ./scripts/tc_netem_setup.sh clear    # 清除規則
```

---

## 三、專案目錄結構與兩人分工建議

| 模組路徑 | 功能職責 | 建議負責組員 |
| :--- | :--- | :---: |
| `src/protocol/mqtt_codec.py` | OASIS MQTT 3.1.1 二進位封包編解碼與主題萬用字元比對 | 組員 A |
| `src/protocol/certs.py` | ECDSA P-256 自簽 TLS 1.3 憑證自動產生 | 組員 A |
| `src/broker/dual_broker.py` | 雙協議 Broker（TCP+TLS 1.3 與 QUIC RFC 9000 / 0-RTT / Migration） | 組員 A |
| `src/netem/impairment_proxy.py` | 跨平台 UDP/TCP 網路劣化與切網模擬代理層（含 Gilbert-Elliott 突發丟包） | 組員 A |
| `scripts/tc_netem_setup.sh` | Linux 核心層 `tc netem` 進階對照腳本 | 組員 A |
| `src/edge/ai_vision.py` | OpenCV Edge AI 偵測引擎（禁區入侵、熱點偵測、模擬廠區／Webcam） | 組員 B |
| `src/edge/edge_clients.py` | 雙協議同步發送 Edge Client（Multi-Stream 映射、0-RTT、連線遷移） | 組員 B |
| `src/metrics/collector.py` | 即時延遲 P50/P95、握手、遷移統計與 CSV/JSON 報表匯出 | 組員 B |
| `src/app.py` & `web/*` | FastAPI 主控後端、WebSocket 推流與零 CDN 即時視覺化監控儀表板 | 組員 B |
| `src/benchmark/run_experiments.py` | 四情境可重現壓測與 Markdown/JSON 報告產生器 | 共同驗證 |

---

## 四、期末繳交打包清單（依課程公告）

1. 打開已自動產出之 12 頁簡報檔 `docs/MQTT_over_QUIC_AIoT_Presentation.pptx`，於第 1 頁補上組員姓名／學號與 Demo 日期（詳細 3 分鐘口頭腳本與老師問答題庫見 `docs/PRESENTATION_AND_QA.md`）。
2. 如需更新實測數據，執行 `python -m src.benchmark.run_experiments` 與 `python scripts/generate_presentation.py` 即可重新產出最新圖表與簡報。
3. 將程式碼（**請排除 `.venv/` 與 `__pycache__/`**）與簡報檔一同壓縮為：`學號1_學號2.zip` 後上傳課程網站。
