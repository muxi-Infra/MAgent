# MAgent 会话持久化与存储适配器约定

本文档记录 `pkg/session/store`、`pkg/session/transcript` 与 `pkg/runtime` 在会话持久化上的架构接缝、扩展入口与多实例并发不变量，供新增条目类型或维护存储适配器（JSONL / MySQL）时参考。

## 1. 条目扩展与单一收敛点

- **编解码与克隆**：`pkg/session/store/codec.go` 的 `entryCodecs` 是所有 `store.Entry` 序列化、反序列化、深拷贝与元数据赋值的唯一注册表。新增 `EntryType` 时，`TestAllDeclaredEntryTypesRegistered` 会强制校验其已注册。
- **转录投影**：需要进入模型上下文的条目在 `pkg/session/transcript/transcript.go` 的 `entryProjectors` 注册，业务层通过 `transcript.CanProject` 判断，不再散落列举具体条目类型。
- **静态守护**：`test/arch_test.go` 的 `TestNoScatteredEntryTypeSwitches` 禁止在白名单（`store/codec.go`、`transcript/transcript.go`、`compaction/compaction.go`、`history.go`）之外的 `pkg/session` 业务文件中对 `*store.*Entry` 做类型 `switch`。

## 2. Store 生命周期接缝

- **`store.Store` vs `store.Factory`**：`store.Store` 只负责已打开会话的读写；`store.Factory` 负责按 `SessionHeader` 创建与按 `sessionID` 打开。`jsonl.NewFactory` 将 `sessionID` 映射为 `<dir>/<sessionID>.jsonl`；`mysql.NewFactory` 持有共享 `*sql.DB`。
- **Runtime 解耦**：`pkg/runtime` 通过 `Config.StoreFactory` 创建或按 ID 打开会话，并在 `StoreFactory == nil` 时于入口返回 `ErrStoreFactoryRequired`。`.golangci.yml`（`depguard`）与 `test/arch_test.go` 共同禁止 `pkg/runtime` 非测试代码直接导入 `store/jsonl` 或 `store/mysql`。

## 3. MySQL 适配器不变量与防坑约定

- **无内存树缓存**：`mysql.Store` 不在实例内存中缓存 `leafID` 或 `entries`，每次读写均以数据库为唯一事实来源，避免多实例并发写同一会话时产生脏读。
- **行锁串行化**：`Append` 与 `SetLeaf` 统一经 `withSessionTx` 在事务内对 `sessions` 对应行执行 `SELECT ... FOR UPDATE` 并校验格式版本，保证并发写时无孤儿 `ParentID`、无重复 `EntryID` 且 `leaf_id` 一致。
- **JSONL 语义对齐**：`SetLeaf` 直接更新 `sessions.leaf_id`（不追加 `LeafRecord`），且传入空 `EntryID` 时与 JSONL 一致返回 `store.ErrNoEntry`。
- **连接池与 Schema**：`mysql.Store` 接收宿主传入的 `*sql.DB`，`Store.Close()` 仅标记实例关闭，绝不关闭共享连接池；表结构由幂等的 `mysql.EnsureSchema` 管理。
- **Payload 与 DSN 边界**：`entries.payload` 使用 `LONGTEXT` 存放 `store.MarshalEntry` 输出的完整 JSON，单条上限受 MySQL 服务端 `max_allowed_packet` 限制；连接 DSN 需包含 `parseTime=true`。
- **共享契约测试**：所有存储适配器必须通过 `pkg/session/store/storetest.RunContractTests` 验证语义等价；MySQL 集成与并发测试通过 `MAGENT_MYSQL_DSN` 环境变量启用。
