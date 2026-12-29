# MQTT over QUIC vs. MQTT over TCP+TLS 1.3 實測效能報告

產生時間：`2026-12-29 10:12:08`

## 1. 建連與重連握手耗時（Base RTT = 60 ms, Loss = 0%）

| 傳輸與握手模式 | 平均耗時 (ms) | 相較 TCP+TLS 節省 |
| :--- | :---: | :---: |
| MQTT over TCP + TLS 1.3 (Cold) | **189.2 ms** | 基準 (0%) |
| MQTT over QUIC (1-RTT) | **131.08 ms** | 30.7% |
| MQTT over QUIC (0-RTT Early Data) | **69.28 ms** | **63.4%** |

## 2. 正常基線 vs. 弱網 10% 丟包（Head-of-Line Blocking 影響）

| 實驗情境 | QUIC Alert Avg / P95 | TCP+TLS Alert Avg / P95 | QUIC P95 降低幅度 | 備註 |
| :--- | :---: | :---: | :---: | :--- |
| 正常基線 (15ms, 0% Loss) | 11.0 / 13.29 ms | 17.89 / 27.67 ms | 相近 | 無丟包時兩者表現接近 |
| 弱網高丟包 (65ms, 10% Loss) | **94.42 / 255.54 ms** | **111.85 / 286.01 ms** | **10.7%** | TCP HoL 阻塞 13 次；QUIC 獨立重傳 45 UDP 封包 |

## 3. 移動網路切換（Wi-Fi ↔ 4G Handover, Base RTT = 45 ms）

| 傳輸協議 | 切網處理機制 | 平均服務中斷時間 | 會話保持 |
| :--- | :--- | :---: | :---: |
| MQTT over QUIC | RFC 9000 Connection Migration (CID 保持 + 路徑驗證) | **0.0 ms** | ✅ 完整保留 (2 次遷移) |
| MQTT over TCP + TLS 1.3 | 4-Tuple 斷裂 (RST) → 偵測斷線 → 完整重建連線 | **396.57 ms** | ❌ 會話中斷 (2 次重建) |
