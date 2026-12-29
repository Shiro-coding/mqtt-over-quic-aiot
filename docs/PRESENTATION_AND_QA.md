# 期末專題簡報大綱與 Demo 問答題庫（30% 技術掌握度滿分攻略）

---

## 一、12 頁口頭報告投影片結構建議（適合 6～8 分鐘報告＋實機展示）

| 頁次 | 投影片標題 | 核心重點與畫面建議 |
| :---: | :--- | :--- |
| **1** | **封面頁** | 專題名稱：《基於 MQTT over QUIC 之弱網／移動環境 AIoT 即時監控與傳輸效能分析》、組員姓名與學號、Demo 日期 |
| **2** | **問題動機與痛點分析** | 傳統 AIoT 採用 `MQTT over TCP + TLS` 在戶外工廠／行動巡檢／弱網環境面臨三大痛點：(1) TCP 單流 **Head-of-Line Blocking** 導致影像封包卡住緊急告警、(2) 弱網重連需 **TCP + TLS + MQTT 3-RTT** 高延遲、(3) Wi-Fi ↔ 4G 切換造成 **TCP 4-Tuple 斷裂** |
| **3** | **核心技術原理：為什麼選擇 MQTT over QUIC？** | 對照表整理 QUIC (RFC 9000) 三大核心特性：UDP 獨立多工串流 (Multi-Stream)、內建 TLS 1.3 0-RTT Session Ticket、Connection ID (CID) 導向之 Connection Migration |
| **4** | **系統整體架構圖** | 貼上本專案四層架構圖（Edge OpenCV AI → Dual Clients → Impairment Proxy → Dual MQTT Broker → Web Dashboard），標示 Port 分配與資料流 |
| **5** | **關鍵實作細節 (一)：MQTT Multi-Stream 主題映射設計** | 說明如何將 OASIS MQTT 3.1.1 封包映射到獨立 QUIC Stream：`Stream #0` 控制面、`Stream #4` 緊急告警 (`aiot/alert/#`)、`Stream #8` 遙測 (`aiot/telemetry/#`)、每幀影像分配獨立短生命週期 Stream (`aiot/frame/#`) |
| **6** | **關鍵實作細節 (二)：0-RTT 與 RFC 9000 連線遷移** | 展示 Broker `SessionTicketStore` 運作流程，以及 Client 更換本機 UDP Port 並呼叫 `change_connection_id()` 後，Broker 依 DCID 保持會話不中斷的時序圖 |
| **7** | **關鍵實作細節 (三)：跨平台網路劣化代理層 & Edge AI** | 說明為何設計跨平台 Proxy（Windows/macOS 免 sudo 穩定實機展示，並保留 Linux `tc netem` 腳本）以及 OpenCV MOG2 禁區入侵＋HSV 過熱異常偵測邏輯 |
| **8** | **實驗設計與測試環境** | 列出四組對照情境：基線 (15ms/0%)、弱網 (65ms/10%)、突發丟包 (90ms/15% Gilbert-Elliott)、移動切網 (45ms + Wi-Fi↔4G Handover) |
| **9** | **實驗結果 (一)：握手建連與 0-RTT 效能對比** | 放入 `benchmark_results/report.md` 的實測長條圖（TCP+TLS vs QUIC 1-RTT vs QUIC 0-RTT 節省比例） |
| **10** | **實驗結果 (二)：弱網 HoL 阻塞與移動切網對比** | 放入 Alert P95 延遲降低幅度、TCP HoL 阻塞次數 vs QUIC 0ms 連線遷移比較表，及儀表板實測截圖 |
| **11** | **現場 Live Demo 流程（4 步驟，約 3 分鐘）** | (1) 基線穩定監控 + 點擊「觸發入侵告警」→ (2) 一鍵切到「弱網高丟包 10%」觀察折線圖分離與 TCP 畫面 lag → (3) 點擊「模擬 Wi-Fi↔4G 切網」展示 QUIC Port 變更 0ms 中斷 vs TCP RST 重建 → (4) 點擊「實測 0-RTT 握手」與（選用）關閉 Multi-Stream A/B 驗證 |
| **12** | **結論、限制討論與兩人分工** | 總結 QUIC 在弱網／移動 AIoT 之優勢與實務取捨（如 UDP 防火牆阻擋回退、CPU 開銷），明確列出組員 A 與組員 B 分工表 |

---

## 二、現場 Live Demo 黃金 3 分鐘腳本（教室／線上皆穩過）

1. **開場 30 秒（基線對照）**：打開 `http://127.0.0.1:8080`，點一下「觸發模擬入侵／過熱事件」，說明左右兩邊影像皆為同一個 OpenCV Edge AI 偵測結果，同步透過真實 QUIC 與 TCP+TLS 送給 Broker；在 15ms / 0% 丟包下兩條曲線幾乎重合。
2. **高潮一 50 秒（暴露 TCP HoL Blocking）**：點擊「**弱網高丟包 (65ms / 10%)**」預設鈕，等待約 8 秒。
   - 指出即時折線圖上 **TCP（橘線）出現劇烈尖峰**，而 **QUIC（藍綠線）維持平穩**；右側長條圖 `告警 Alert` 通道差距最明顯。
   - **進階加分動作**：當場取消勾選「`QUIC Multi-Stream 獨立通道`」3 秒再勾回來，向老師證明：「如果只把 MQTT 全部塞在 QUIC 單一 Stream #0，同樣會發生 HoL 阻塞；正是我們的多串流主題映射解決了這個問題！」
3. **高潮二 50 秒（Wi-Fi ↔ 4G 移動連線遷移）**：切到「行動 4G (45ms / 4%)」，點擊「**模擬 Wi-Fi ↔ 4G 切網**」。
   - 立刻指出右上角與下方 Protocol Inspector：`QUIC` 的本機端點 Port 變了、CID 保留、`0 ms 中斷` 且畫面繼續流暢更新；而 `TCP` 畫面跳出紅色斷線重建橫幅，歷史明細表直接列出 TCP 數百毫秒的服務中斷。
4. **收尾 30 秒（0-RTT 握手實測）**：點擊「**實測 0-RTT vs. TCP+TLS 握手**」，右側長條圖自動切換成三根對比柱狀圖，現場秀出真實量測到的 TCP+TLS、QUIC 1-RTT、QUIC 0-RTT 毫秒數。

---

## 三、老師 Demo 問答（30%）高頻必考題與滿分回答參考

### Q1：為什麼 MQTT over QUIC 能解決 Head-of-Line Blocking？如果我只用單一 QUIC Stream 傳全部 MQTT Topic 會有效果嗎？
> **滿分答法**：TCP 在傳輸層只有一條嚴格有序的位元組串流，只要一個重載影像封包（`aiot/frame`）掉包，後面已經到達的小封包（如緊急 `aiot/alert`）也必須在核心緩衝區乾等重傳。如果把 MQTT 全部塞在 QUIC 單一 Stream 內，**依然會發生 Stream 內的 HoL 阻塞**（本系統控制列支援一鍵關閉 Multi-Stream 驗證這點）。因此我們參照 EMQX / OASIS 設計，將控制面、緊急告警、遙測與每幀影像分別映射到獨立的 QUIC Stream，讓單一影像幀掉包只影響該幀對應的 Stream，完全不阻塞告警通道。

### Q2：QUIC 的 0-RTT 是怎麼做到的？它有沒有安全風險？在 AIoT 場景要注意什麼？
> **滿分答法**：Client 首次以 1-RTT 完成 TLS 1.3 握手後，Broker 的 `SessionTicketStore` 會核發 `NewSessionTicket`。重連時 Client 直接用快取的 PSK（Pre-Shared Key）加密 Early Data，把 MQTT `CONNECT` 封包和 QUIC Initial 一起在第一個 flight 送出，因此整體建連時間可逼近 1 RTT 甚至省去額外握手往返。安全風險是 **0-RTT 缺乏前向安全且可能遭受重放攻擊 (Replay Attack)**，因此在實務 AIoT 系統中，0-RTT 只建議夾帶冪等操作（如 `CONNECT`、查詢、感測器最新狀態上報），而不可逆控制指令（例如遠端開門、斷電控制）應等 1-RTT 握手完成後再發送。

### Q3：QUIC Connection Migration 在你們的系統裡是「模擬動畫」還是「真實協議行為」？
> **滿分答法**：是**真實的 RFC 9000 協議層遷移**。我們使用 `aioquic` 實作真實 UDP QUIC Server 與 Client。點擊切網時，`EdgeMqttQuicClient.migrate_connection()` 會真的建立一個全新 ephemeral port 的 UDP Socket、呼叫 `change_connection_id()` 輪換 CID 並關閉舊 Socket；我們的 UDP Proxy 也針對每個客戶端 Port 建立獨立上游 Socket，因此 Broker 確實是從**全新的來源 Port** 收到帶有相同 DCID 的 QUIC 封包，並由 `aioquic` 執行 RFC 9000 路徑驗證（`PATH_CHALLENGE` / `PATH_RESPONSE`），全程不中斷 MQTT 會話。

### Q4：你們的網路劣化是怎麼做的？跟 Linux `tc netem` 有什麼差異？
> **滿分答法**：我們同時提供兩種方式：預設使用跨平台 Python **UDP/TCP Impairment Proxy**，優點是免 `root` 權限、在 Windows/macOS 筆電教室實機展示零環境風險。其中 QUIC 端是**真實丟棄並延遲 UDP Datagram**，完全交由 `aioquic` 內建的 RFC 9000 丟包偵測與 PTO 重傳引擎處理；TCP 端則在單一有序位元流上以 MSS（1200B）為單位模擬 Fast Retransmit 與 RTO 阻塞延遲，並在切網時對 Socket 送出真實 `TCP RST`（`SO_LINGER`）。另外專案 `scripts/tc_netem_setup.sh` 也提供 Linux 核心層 `tc netem` 腳本，方便在 Linux 實機進行核心層驗證。

### Q5：既然 QUIC 這麼好，為什麼業界不是所有 IoT 設備都直接全面換成 MQTT over QUIC？
> **滿分答法**：主要有三個實務考量：(1) **企業／電信防火牆對 UDP 443/14567 的限速或阻擋**，實務上需要實作 Happy Eyeballs 回退到 TCP+TLS；(2) **MCU 資源限制**：QUIC 強制內建 TLS 1.3 與較複雜的狀態機，在低階資源受限單晶片（如數十 KB RAM 的舊款 MCU）上跑起來比純 TCP MQTT 吃資源，比較適合 Edge Gateway、車聯網 (IoV)、無人機、智慧攝影機等具一定算力的邊緣裝置；(3) **CPU 開銷**：QUIC 運作於 User-space，封包加解密與 UDP I/O 缺乏傳統 TCP 的硬體卸載（TSO/GRO）成熟度，在高併發 Broker 端需要較高 CPU 最佳化。

### Q6：你們在系統裡實作了哪些 MQTT 協議機制？QoS 0 跟 QoS 1 怎麼分工？
> **滿分答法**：我們依據 OASIS MQTT 3.1.1 規格實作了完整的二進位 Codec（`CONNECT`/`CONNACK`/`PUBLISH`/`PUBACK`/`SUBSCRIBE`/`SUBACK`/`PINGREQ`/`PINGRESP`/`DISCONNECT` 與 `+`/`#` 主題比對，外加 `Last Will & Testament` 遺囑訊息）。在應用層：`aiot/alert/#`（緊急入侵／過熱告警）與 `aiot/telemetry/#` 採用 **QoS 1** 確保至少送達一次；而高頻覆蓋型影像幀 `aiot/frame/snapshot` 採用 **QoS 0**，避免過期舊畫面佔用重傳資源，並結合 QUIC 獨立短生命週期 Stream 防止舊幀卡住新幀。

### Q7：Edge AI 辨識部分怎麼運作？如果現場沒攝影機怎麼辦？
> **滿分答法**：我們使用 OpenCV 建構真實的電腦視覺推論管線：以 **MOG2 背景相減法**配合形態學濾波與輪廓偵測追蹤人員／移動物件，計算中心點是否進入廠區紅色禁區（ROI）觸發 `INTRUSION_ALERT`，並以 **HSV 色彩空間閾值**偵測異常高溫熱點觸發 `THERMAL_ALERT`。為確保教室實機展示穩定，系統支援無縫切換「內建智慧廠區動態模擬場景」與「筆電瀏覽器即時攝影機 (Webcam)」，兩者皆走完全相同的 OpenCV 辨識與雙協議 MQTT 發送流程。
