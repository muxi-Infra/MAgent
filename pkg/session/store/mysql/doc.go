// Package mysql 提供基于 database/sql 与 go-sql-driver/mysql 的会话持久化存储实现。
//
// 使用注意：
//  1. 传入的 *sql.DB 连接池由宿主管理，Store.Close 不会关闭该连接池。
//  2. DSN 需包含 parseTime=true（例如 user:pass@tcp(127.0.0.1:3306)/magent?parseTime=true）。
//  3. entries.payload 使用 LONGTEXT 存储单条 JSON，单条条目大小受 MySQL 服务端
//     max_allowed_packet 配置限制，超过限制时 Append 将返回驱动错误。
package mysql
