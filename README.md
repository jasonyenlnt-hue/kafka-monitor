# Kafka Monitor

繁體中文 Kafka 管理介面，使用 .NET 10 Blazor Web App 與 Confluent.Kafka 建置。可設定多個 Kafka 叢集，在叢集間切換，瀏覽 Topic、訊息、設定、Consumer Groups 與 Partitions。

## 功能

- 多組叢集設定、切換與連線測試
- Topic 搜尋及內部 Topic 篩選
- 訊息依時間由新到舊排列，支援時間區間、Key 比對和 25／50／100 筆分頁
- 單筆訊息詳情：JSON、原始文字、Base64、Headers 與複製
- Topic 設定、Consumer Groups／Lag 和 Partition／Offset 檢視
- SQLite 儲存叢集設定；密碼以 ASP.NET Core Data Protection 保護

## 執行

需要 .NET 10 SDK。從 repository 根目錄執行：

```powershell
dotnet restore KafkaMonitor/KafkaMonitor.csproj
dotnet run --project KafkaMonitor/KafkaMonitor.csproj
```

首次啟動會建立示範叢集與虛構資料。選擇「連線管理」新增 Kafka 叢集，填入 Bootstrap Servers 和所需的安全設定，再測試並儲存。未設定叢集前，示範資料不會連線到 Kafka。

## 本機資料與憑證

執行時資料寫入 `KafkaMonitor/App_Data/`，包含 SQLite 資料庫和 Data Protection 金鑰。此目錄已加入 `.gitignore`，不應提交到版本控制。多台伺服器部署時，需為資料庫與 Data Protection 金鑰規劃受保護的持久化儲存。

目前沒有應用程式登入與角色控管；請勿將此版本直接公開到網際網路。正式部署前，請加上身分驗證、授權與安全的機密管理，並以目標 Kafka 叢集驗證 ACL、TLS 憑證及 SASL 設定。

## 開發狀態

目前包含可操作的 Blazor 畫面與 Kafka 讀取服務。訊息掃描有上限，計畫中的背景查詢進度、固定結果快照與大範圍訊息索引仍待完成。詳見 [Kafka Monitor 開發計畫](KAFKA-MONITOR-PLAN.md)。
