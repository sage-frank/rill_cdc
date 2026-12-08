//! 构建期注入版本信息，让 `--version` 能定位到具体提交。
//!
//! 只有 `Cargo.toml` 里的版本号是不够的：线上拿着 `0.2.0` 无法判断跑的是哪个提交、
//! 是否带本地未提交改动。这里把 git 短 SHA 编译进二进制，排查时一眼能对上。
//!
//! 拿不到 git（从 tarball 构建、CI 里没有 .git）时回退为 `unknown`，不能让构建失败。

use std::process::Command;

fn main() {
    // 触发条件必须覆盖「提交产生」与「源码变化」两种情况：
    // - .git/HEAD 本身只是 `ref: refs/heads/main`，commit 不改变它的内容；
    //   真正每次提交都会追加的是 .git/logs/HEAD。
    // - 改源码时 cargo 会重编 crate，但不会自动重跑构建脚本，
    //   不声明 src 的话 SHA 会停留在上一次的值。
    println!("cargo:rerun-if-changed=.git/HEAD");
    println!("cargo:rerun-if-changed=.git/logs/HEAD");
    println!("cargo:rerun-if-changed=src");
    println!("cargo:rerun-if-changed=Cargo.toml");
    // 允许 CI 显式覆盖（例如构建制品时传入期望的提交号）。
    println!("cargo:rerun-if-env-changed=RILL_CDC_BUILD_SHA");

    let sha = std::env::var("RILL_CDC_BUILD_SHA")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| git(&["rev-parse", "--short=7", "HEAD"]))
        .unwrap_or_else(|| "unknown".into());

    // 带未提交改动时标注出来，避免把「本地魔改版」当成正式版本排查。
    let dirty = git(&["status", "--porcelain"])
        .map(|s| !s.trim().is_empty())
        .unwrap_or(false);

    let sha = if dirty { format!("{sha}-dirty") } else { sha };
    println!("cargo:rustc-env=RILL_CDC_BUILD_SHA={sha}");
}

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8(out.stdout).ok()?.trim().to_string();
    (!s.is_empty()).then_some(s)
}
