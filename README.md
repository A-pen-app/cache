# cache
Cache library for Apen services

## Config

| 欄位 | 說明 |
| --- | --- |
| `Prefix` | key 前綴，實際 key 為 `<Prefix>:<key>` |
| `Type` | `TypeLocal`（ristretto）或 `TypeRedis` |
| `RedisURL` | `TypeRedis` 必填 |
| `PoolSize` | Redis 連線池大小；0 沿用 go-redis 預設（每個 `GOMAXPROCS` 10 條） |
| `OpTimeout` | 呼叫端等一次 Redis 操作的上限，含等連線、建立連線、交握、指令與重試；0 沿用 go-redis 各步驟的預設。`TypeLocal` 不使用。設了之後，連線池沒有閒置連線、也還沒滿，操作要建新連線時，會在呼叫端放棄後繼續在背景跑完，最多 1 秒（`LongOpTimeout` 更長時取它），讓慢網路上的新連線能建完放回連線池；有閒置連線時照常在期限內跑，不另開 goroutine；連線池滿了也在期限內跑，不在背景排隊等別人用完的連線。所以呼叫端看到逾時的寫入，最晚 1 秒後仍可能寫進 Redis |
| `LongOpTimeout` | 經 `WithLongOpTimeout(ctx)` 的操作改用這個期限，給寧可多等也不要寫入失敗的呼叫端（例如登入鎖定）。0 等於 `OpTimeout`；要先設 `OpTimeout`，且不能比它短，否則 `Initialize` 會 panic。建立連線的期限 (`DialTimeout`) 也用這個值，所以 Redis 斷線恢復後，要等到這個期限再加 1 秒 (go-redis 背景試連失敗後固定等 1 秒) 才會再連上 |

## API

| 函式 | 說明 |
| --- | --- |
| `Set` / `SetWithTTL` | 寫入單一 key |
| `SetNXWithTTL` | key 不存在才寫入，回傳有沒有寫入；並發時只有一個會寫入。回錯時不確定有沒有寫入（逾時的寫入可能晚到）；極少數情況回 false 也可能是自己寫進去的（斷線後 go-redis 重送，撞到自己剛寫的 key），一定要知道的呼叫端要寫入自己的值再讀回比對 |
| `MSetWithTTL` | 一次寫入多個 key、同一 TTL；Redis 用單一 pipeline 一次往返 |
| `Get` | 讀單一 key，不存在回 `ErrorNotFound`，內容型別不符回 `ErrorDecode` |
| `MGet` | 一次讀多個 key（Redis 用 `MGET`），不存在的位置為 `T` 的零值；任一個型別不符就整個回 `ErrorDecode` |
| `Delete` | 刪除單一 key |
| `WithLongOpTimeout` | 回傳新的 context，之後用它的操作改用 `LongOpTimeout` |

值以 gob 編碼。gob 會把空 slice 還原成 `nil`，`MGet` 無法區分「存了空 slice」與「不存在」；需要快取空結果時，存成帶非零欄位的 struct。
