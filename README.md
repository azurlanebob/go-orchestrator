# azurlanebob/go-orchestrator

**AI-Native GitOps Orchestrator (Linear Webhook ➔ AI Tech Review ➔ Slack / Workflow Automation)**

## 核心設計（嚴守專案守則）

- **1 秒內必回 HTTP 200**：`POST /webhooks/linear` 驗證 `Linear-Signature` (HMAC-SHA256) 後立即回傳 `200 OK`，並啟動非同步 **Goroutine** 執行 AI 需求審查，絕不阻塞 Webhook 主執行緒。
- **介面隔離與依賴注入**：`LinearClient`、`TicketReviewer`、`Notifier` 皆以 Go Interface 封裝，支援任意抽換 LLM Provider（預設複用 Groq `qwen/qwen3.8-27b`）。
- **自動化需求把關（PM Phase）**：
  - 審查 Linear 新建 Issue 是否具備足夠技術細節（API 參數、DB 關聯、驗收條件）
  - 細節不足 ➔ 自動在 Linear 留言列出追問清單（並可同步推播 Slack）
  - 細節充足 ➔ 自動留言技術實作建議，並將狀態推進至 `Ready for Dev`（或團隊 `Todo`）
- **可觀測性**：結構化 JSON 日誌 + **OpenTelemetry OTLP** 直送 New Relic (`azurlanebob-go-orchestrator`)。
