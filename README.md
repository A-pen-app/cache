# cache
Cache library for Apen services

## Config

| 欄位 | 說明 |
| --- | --- |
| `Prefix` | key 前綴，實際 key 為 `<Prefix>:<key>` |
| `Type` | `TypeLocal`（ristretto）或 `TypeRedis` |
| `RedisURL` | `TypeRedis` 必填 |
| `PoolSize` | Redis 連線池大小；0 沿用 go-redis 預設（每個 `GOMAXPROCS` 10 條） |
| `OpTimeout` | 單次 Redis 操作的總期限，含等連線、建立連線、交握、指令與重試；0 沿用 go-redis 各步驟的預設。`TypeLocal` 不使用 |

## API

| 函式 | 說明 |
| --- | --- |
| `Set` / `SetWithTTL` | 寫入單一 key |
| `SetNXWithTTL` | key 不存在才寫入，回傳有沒有寫入；並發時只有一個會寫入。回錯時不確定有沒有寫入（逾時的寫入可能晚到） |
| `MSetWithTTL` | 一次寫入多個 key、同一 TTL；Redis 用單一 pipeline 一次往返 |
| `Get` | 讀單一 key，不存在回 `ErrorNotFound`，內容型別不符回 `ErrorDecode` |
| `MGet` | 一次讀多個 key（Redis 用 `MGET`），不存在的位置為 `T` 的零值；任一個型別不符就整個回 `ErrorDecode` |
| `Delete` | 刪除單一 key |

值以 gob 編碼。gob 會把空 slice 還原成 `nil`，`MGet` 無法區分「存了空 slice」與「不存在」；需要快取空結果時，存成帶非零欄位的 struct。
