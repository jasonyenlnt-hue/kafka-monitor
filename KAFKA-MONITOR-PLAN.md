# Kafka Monitor 開發計畫書

## 1. 專案目標

建立一套以 ASP.NET Core Blazor 開發的 Kafka Web 管理介面。使用者可儲存多組 Kafka 叢集連線，在叢集間切換，瀏覽目前連線帳號可見的所有 Topic，並查看各 Topic 的訊息、設定、Consumer Groups 與 Partitions。介面先由 Google Stitch 設計，再套用到 Blazor 元件。

初版採 Kafka 唯讀操作與手動重新整理。連線設定可在 Web 介面新增及修改。整份計畫以內部部署、單一應用程式執行個體為起點，Kafka 叢集版本、驗證方式與實際資料量於開發前期確認。

## 2. 功能與使用流程

| 功能 | 初版規格 |
| --- | --- |
| 多組 Server | 新增、編輯、移除及測試連線。每組設定代表一個叢集，可填入多個 Bootstrap Servers。支援顯示名稱、端點、驗證方式及憑證設定。 |
| 叢集切換 | 從全站頂部的下拉選單切換叢集，顯示連線中、已連線或失敗。切換時取消舊叢集的查詢並清除舊資料，只有新叢集的回應能更新畫面。 |
| Topic Explorer | 列出該叢集帳號可見的所有 Topic，提供名稱搜尋及重新整理。內部 Topic 可透過開關顯示。空清單、連線失敗和權限不足各有對應提示。 |
| Topic 詳細頁 | 點選 Topic 後進入詳情，預設開啟「訊息」，可切換「設定」、「消費者群組」、「分割區」。各分頁獨立載入，單一分頁失敗時仍可操作其他分頁。 |
| 訊息列表 | 依 Kafka 記錄時間由新到舊排列，欄位依序顯示 Offset、Key、Value 預覽、大小、Partition、時間。支援上一頁、下一頁及每頁 25／50／100 筆，預設 50 筆。 |
| 時間與 Key 查詢 | 預設最近 1 小時，另有最近 24 小時、自訂起訖與全部保留期間。Key 提供精確比對、包含與 Null Key 選項。時間與 Key 可組合，所有欄位可一併重設。 |
| 單筆訊息詳情 | 點選任一列開啟側邊詳情，查看完整 Key、Value、Headers、時間、時間戳類型、Topic、Partition、Offset 與資料大小。支援 JSON 格式化、原始文字、二進位 Base64 與複製。清楚區分 Null、空值及 tombstone。 |
| Topic 設定 | 顯示 `cleanup.policy`、`retention.ms`、`retention.bytes`、`message.timestamp.type` 等可讀設定、有效值及來源。敏感或不可讀欄位顯示對應狀態。 |
| Consumer Groups | 顯示對該 Topic 有 Partition 指派或已提交 Offset 的群組，包含目前無成員但保有 Offset 的群組。顯示 Group ID、狀態、成員數、Partition、Committed Offset 和 Lag。 |
| Partitions | 顯示 Partition ID、Leader、Replicas、ISR、Log Start Offset 與查詢當下的可讀 End Offset。無 Leader、部分資訊不可讀及空分割區各自標示。 |

操作路徑為「新增並測試連線 → 選擇叢集 → 搜尋並開啟 Topic → 篩選與翻頁 → 開啟單筆訊息」。叢集與 Topic 識別碼放入路由，讓重新整理、瀏覽器返回及連結分享能回到正確的 Topic。查詢 Key 和連線機密保留在伺服器端或當前介面狀態。

## 3. Google Stitch 畫面設計

以桌面優先的內部管理工具設計。頂部固定顯示叢集切換及狀態，左欄是可搜尋的 Topic 清單，主區使用四個分頁。版面以表格為主，Kafka 識別碼、Offset 和 Payload 使用等寬字呈現。窄螢幕將 Topic 清單收進側欄，詳情面板可佔滿畫面，表格以區域捲動保留可讀性。

| Stitch 畫面 | 必須呈現的內容 |
| --- | --- |
| Server 管理 | 已儲存叢集清單、新增與編輯表單、驗證欄位、測試連線按鈕與結果。尚無叢集時提供新增入口。 |
| Topic Explorer | 叢集切換、連線狀態、Topic 搜尋、內部 Topic 開關、選取狀態及空清單。 |
| Topic 詳情 · 訊息 | 時間區間、Key 比對模式與查詢按鈕，訊息表格依 Offset、Key、Value 預覽、大小、Partition、時間排列，並提供每頁筆數、頁碼與上一頁／下一頁。加繪查詢進行中、無符合記錄及查詢未完成狀態。 |
| 訊息詳情 | 從表格開啟右側面板，內容包含訊息中繼資料、JSON／原始或 Base64 檢視、Headers 和複製按鈕。 |
| Topic 詳情 · 設定 | 設定項目、值與來源，區分預設值、覆寫值及受保護欄位。 |
| Topic 詳情 · 消費者群組 | 群組列表、狀態、Lag 與展開後的成員及分割區 Offset。 |
| Topic 詳情 · 分割區 | Leader、Replicas、ISR 與 Offset 表格，顯示異常與查詢時間。 |

交付 Stitch 桌面畫面、訊息頁與詳情的窄螢幕變體，以及可開啟的使用流程。設計檢查包含中文介面、長 Topic 名稱、鍵盤焦點、欄位標籤、表格空狀態，以及可用文字辨識的連線與錯誤狀態。[Google Stitch 官方介紹](https://blog.google/innovation-and-ai/models-and-research/google-labs/stitch-ai-ui-design/)

### 可直接貼入 Stitch 的設計提示

> 為 Kafka Monitor 設計繁體中文、桌面優先的 Web 管理介面。操作人員要在多組 Kafka 叢集間切換，搜尋並點開 Topic，再依記錄時間和 Key 篩選訊息。全站頂部放叢集選單與連線狀態，左欄放可搜尋的 Topic 列表。Topic 詳情分為「訊息」「設定」「消費者群組」「分割區」四個分頁。訊息分頁放時間起訖、Key 精確／包含／Null 比對、查詢與重設。表格依時間由新到舊排列，欄位依序為 Offset、Key、Value 預覽、大小、Partition、時間，頁底放每頁 25／50／100 筆和前後翻頁。點列後開啟右側詳情面板，展示 Headers、完整 Key 和 Value、JSON 與原始資料檢視。另畫出 Server 管理和測試連線、三個資料分頁，以及查詢進行中、無結果、權限不足等狀態。用虛構的 Topic 名稱與 Payload。為訊息列表和詳情各提供窄螢幕版本，維持清楚的鍵盤焦點和欄位標籤。

## 4. Blazor 與 Kafka 架構

| 層級 | 規劃 |
| --- | --- |
| Web | .NET 10 LTS、ASP.NET Core Blazor Web App。Topic 與 Server 管理頁採 Interactive Server。Razor 元件對應頂部導覽、Topic 側欄、查詢表單、訊息表格與詳情面板。瀏覽器透過 Blazor 與伺服器互動。 |
| 應用服務 | 連線管理、Topic 查詢、群組查詢與訊息搜尋各由伺服器端服務負責。背景工作處理 Kafka 掃描、查詢進度、取消及暫存清理。 |
| Kafka | 使用 `Confluent.Kafka`。AdminClient 用於 Metadata、Topic 設定、Consumer Groups 和 Offset 查詢。訊息讀取以獨立 Consumer 手動指派 Partition 與 Offset，使用 `read_committed` 並關閉 Offset 自動儲存及提交，避免改動業務群組。 |
| 設定與機密 | SQLite 儲存叢集連線設定與機密參照。開發環境由 .NET User Secrets 或環境變數提供憑證，部署時由伺服器端機密儲存提供。Web 表單送出的密碼只在伺服器端寫入機密儲存，編輯時顯示已設定狀態並支援更換。 |
| 權限 | 應用程式區分瀏覽與連線管理權限，叢集使用最小必要 Kafka ACL。檢視內容時用文字編碼呈現 Payload，記錄操作與錯誤代碼時省略機密和訊息內容。 |

[.NET 支援政策](https://dotnet.microsoft.com/en-us/platform/support/policy) · [Blazor Render Modes](https://learn.microsoft.com/en-us/aspnet/core/blazor/components/render-modes?view=aspnetcore-10.0) · [Confluent .NET AdminClient API](https://docs.confluent.io/platform/current/clients/confluent-kafka-dotnet/_site/api/Confluent.Kafka.IAdminClient.html) · [Confluent .NET Consumer API](https://docs.confluent.io/platform/current/clients/confluent-kafka-dotnet/_site/api/Confluent.Kafka.IConsumer-2.html)

初版優先支援 `PLAINTEXT`、`SSL`、`SASL_SSL` 搭配 PLAIN 或 SCRAM，實際驗證方式依目標叢集檢查。測試連線先驗證 Bootstrap Servers、TLS／SASL 與 Metadata 存取，個別 Topic、設定或群組的 ACL 結果由各頁顯示。

Lag 以同一輪查詢的各 Partition 可讀 End Offset 減 Committed Offset，介面標示使用的基準與查詢時間。Offset 差值可能跨越刪除或壓縮造成的缺口。未提交、Offset 過期或權限不足時顯示原因，僅在有可比較的 Offset 時顯示 Lag。[Confluent ListOffsets 選項](https://docs.confluent.io/platform/current/clients/confluent-kafka-dotnet/_site/api/Confluent.Kafka.Admin.ListOffsetsOptions.html)

## 5. 訊息查詢與分頁

1. **定義篩選條件。** 時間以 UTC 比對，介面以使用者時區顯示並標明時區。自訂範圍使用 `[開始, 結束)`，套用到 Kafka 記錄的時間戳。時間未知的記錄只出現在「全部保留期間」，排在有時間戳的記錄後。有效 UTF-8 Key 採區分大小寫的文字比對，Null Key 可單獨篩選，二進位 Key 支援以 Base64 輸入做精確比對。
2. **固定讀取範圍。** 開始查詢時擷取當下的 Partition 清單，以及每個 Partition 的起始 Offset 和可讀上界。上界採相同隔離層級的 Latest Offset，支援交易的叢集須驗證對應到 Last Stable Offset。時間起點可透過 `OffsetsForTimes` 縮小掃描範圍，前提是已驗證目標 Broker 的回傳語意適用。由於 Producer 的時間戳可亂序，掃描時逐筆檢查時間與 Key，直到固定的 Offset 上界。遇到時間超過篩選終點的記錄時，仍需繼續檢查該 Partition 的後續記錄。[Apache Kafka 協定](https://kafka.apache.org/protocol.html) · [Confluent OffsetsForTimes](https://docs.confluent.io/platform/current/clients/confluent-kafka-dotnet/_site/api/Confluent.Kafka.IConsumer-2.html)
3. **先完成排序，再開放翻頁。** 查詢在背景分批讀取各 Partition，把符合條件的時間、座標與有限預覽寫入短期 SQLite 查詢結果。掃描完成後按 `Timestamp DESC, Partition ASC, Offset DESC` 產生排序索引，以固定的排序位置分頁。同一毫秒的結果也有穩定順序。變更每頁筆數回到第一頁並沿用結果，切換篩選或按重新整理則開新查詢。畫面顯示查詢時間、進度與取消操作。
4. **按需載入完整訊息。** 點選表格列時使用叢集、Topic、Partition 與 Offset 重新讀取。必須核對實際回傳的座標，避免遇到 Offset 缺口時誤顯示後一筆。若訊息已被清除、查詢已過期或權限變更，顯示具體狀態。
5. **處理長時間與失敗查詢。** 全部保留期間可執行背景掃描，成本隨 Partition 數、資料量與 Key 查詢範圍增加。設定每叢集並行數、讀取速率、暫存大小與查詢生命週期，具體門檻由實測決定。超時、留存邊界前進、Topic 重建或部分 Partition 讀取失敗時，畫面標示查詢未完成並給出原因。Kafka 留存與壓縮可在掃描中持續發生，查詢以實際讀到的記錄為準。暫存由同一使用者、叢集及查詢存取，過期或取消後清除。

## 6. 開發順序與交付

| 階段 | 工作與交付物 |
| --- | --- |
| 1. Stitch 設計 | 建立畫面、分頁與操作流程。確認關鍵狀態、桌面與窄螢幕設計。交付 Stitch 專案連結及畫面清單。 |
| 2. Blazor 與連線 | 建立 Web App、權限與叢集設定，完成連線測試、切換及 Topic Explorer。驗證目標 Broker 的 TLS／SASL、ACL、Offset 查詢及支援版本。 |
| 3. 訊息瀏覽 | 實作背景掃描、時間／Key 篩選、全域排序、分頁與單筆詳情。以亂序時間戳、交易、稀疏 Offset 與大資料量驗證正確性及效能。 |
| 4. Topic 資訊 | 完成設定、Consumer Groups、Partitions 分頁，驗證群組發現、Lag 計算及部分權限情境。 |
| 5. 整合與部署 | 使用至少兩組 Kafka 測試叢集完成端到端測試。交付 Blazor 原始碼及設定、部署與操作說明。 |

## 7. 驗收條件

- 儲存兩組以上叢集並成功切換。用兩個叢集內的同名 Topic 測試，確認列表、訊息和連線狀態對應目前所選叢集。
- Topic Explorer 可搜尋及開啟叢集授權範圍內的 Topic。四個分頁各自顯示資料、空狀態或明確的失敗原因。
- 使用三個以上 Partition，建立亂序與同毫秒時間戳。驗證訊息全域排序、改選每頁筆數、往返翻頁及新增訊息後重新查詢。相同查詢的各頁結果沒有重複或遺漏。
- 驗證時間起訖、時區換算、Key 精確與包含、Null Key 及時間／Key 合併查詢。使用保留期間超過 24 小時的測試資料確認「全部保留期間」可找到較舊訊息。
- 打開任一筆記錄能正確顯示完整 Key、Value、Headers、Partition 與 Offset。驗證空字串、tombstone、二進位、重複名稱的 Headers 及有缺口的 Offset。
- 驗證進行中與已中止的 Kafka 交易、留存清除與壓縮，以及查詢取消和重新執行。查詢期間業務 Consumer Group 的已提交 Offset 維持原值。
- 驗證無成員但仍有已提交 Offset 的群組、未提交 Offset、部分 Kafka ACL 及無 Leader 狀態。Lag 與 Partitions 欄位可和 Kafka 管理工具交叉核對。
- Stitch 畫面與 Blazor 實作可走完主要流程，並可用鍵盤操作查詢、分頁與詳情面板。在大量訊息情境記錄查詢完成時間、暫存使用量與 Kafka 讀取量，據此設定部署門檻。

## 8. 實作進度

- **Stitch 設計完成：** 建立 A／B 兩版與連線管理、設定、群組及分割區畫面；依選定的 B 版將表格順序定為 Offset、Key、Value 預覽、大小、Partition、時間。
- **Blazor 基礎功能完成：** 建立 .NET 10 Blazor Web App；支援多組叢集設定與叢集切換、Kafka 連線測試、Topic 清單、Topic 設定／Consumer Groups／Partitions、訊息時間與 Key 篩選、每頁筆數、翻頁和單筆詳情。連線設定以 SQLite 儲存，密碼使用 ASP.NET Core Data Protection 加密。
- **Kafka 整合進行中：** 實際 Kafka 連線服務已接入，但尚未以目標叢集與其 ACL、TLS 憑證和 SASL 設定完成端到端驗證。訊息查詢目前採有上限的逐 Partition 掃描；計畫中的背景工作、固定查詢快照及大範圍結果索引仍待完成。
- **後續階段：** 完成查詢快照與取消／進度、不同交易和 Offset 缺口情境、權限控制、完整錯誤狀態及部署說明，再以至少兩個測試叢集執行驗收。
