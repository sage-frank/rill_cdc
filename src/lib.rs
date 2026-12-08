//! rill_cdc：MySQL binlog 实时 CDC。
//!
//! 分层约定（依赖单向向下，禁止反向）：
//!
//! ```text
//! cli  →  pipeline  →  { source, decode, ddl, sink, state }  →  { model, config }
//! ```
//!
//! - `decode` / `ddl`：纯函数，不出现 sqlx、不出现 async，可脱离数据库单测。
//! - `source`：唯一与 MySQL 打交道的层。
//! - `pipeline`：编排与状态机。

pub mod cli;
pub mod config;
pub mod decode;
pub mod ddl;
pub mod metrics;
pub mod model;
pub mod pipeline;
pub mod preflight;
pub mod sink;
pub mod snapshot;
pub mod source;
pub mod state;
