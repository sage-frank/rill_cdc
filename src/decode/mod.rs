//! 纯解码层：时间类型、字段值、GTID 集合。
//!
//! 不依赖 IO、不依赖 async，可以脱离数据库直接单测。

pub mod gtid_set;
pub mod temporal;
pub mod value;
