//! 可执行入口。全部逻辑在库里，这里只负责启动，便于 `tests/` 覆盖内部模块。

fn main() -> anyhow::Result<()> {
    rill_cdc::cli::run()
}
