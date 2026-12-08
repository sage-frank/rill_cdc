#!/usr/bin/env bash
# 版本一致性校验：拦住「改了代码但没升版本」「升了版本但没写 CHANGELOG」
# 「CHANGELOG 与 Cargo.toml 版本不一致」「tag 打错版本」四类问题。
#
# 本地可用 `bash scripts/check-version.sh` 预检，CI 在 version job 里跑同一份逻辑。
# 规则说明见 docs/versioning.md。
set -euo pipefail

fail() {
  echo "::error::$*" >&2
  echo "版本校验失败：$*" >&2
  exit 1
}

cd "$(dirname "$0")/.."

# ---------- 1. Cargo.toml 的 version ----------
cargo_version=$(sed -nE 's/^version = "([^"]+)".*/\1/p' Cargo.toml | head -1)
[ -n "$cargo_version" ] || fail "无法从 Cargo.toml 解析 version"

# ---------- 2. CHANGELOG 最新已发布小节 ----------
# 跳过 [Unreleased]，取第一个 x.y.z 小节标题。
changelog_version=$(grep -oE '^## \[[0-9]+\.[0-9]+\.[0-9]+\]' CHANGELOG.md | head -1 | tr -d '[]#\ ' || true)
[ -n "$changelog_version" ] || fail "CHANGELOG.md 里没有 x.y.z 版本小节"
[ "$cargo_version" = "$changelog_version" ] ||
  fail "Cargo.toml 版本 ${cargo_version} 与 CHANGELOG 最新小节 ${changelog_version} 不一致"

# ---------- 3. 相对最近 tag，版本必须前进 ----------
last_tag=$(git describe --tags --abbrev=0 --match 'v[0-9]*' 2>/dev/null || true)
if [ -z "$last_tag" ]; then
  echo "尚无 v* tag，跳过增量比较（当前 ${cargo_version}）"
  exit 0
fi
tag_version=${last_tag#v}

# 3a. tag 就在 HEAD 上：发布提交，版本必须与 tag 完全一致。
#     工作区有未提交改动时跳过——那说明正在为下一个版本改代码，tag 还停在旧提交上。
if [ -z "$(git status --porcelain)" ]; then
  head_tags=$(git tag --points-at HEAD | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' || true)
  for t in $head_tags; do
    [ "${t#v}" = "$cargo_version" ] ||
      fail "HEAD 上的 tag ${t} 与 Cargo.toml 版本 ${cargo_version} 不一致"
  done
fi

# 3b. tag 之后有代码改动：版本必须严格大于 tag。
changed=$(git diff --name-only "${last_tag}..HEAD")
if printf '%s\n' "$changed" | grep -qE '^(src/|tests/|build\.rs|Cargo\.toml|Cargo\.lock)'; then
  if [ "$cargo_version" = "$tag_version" ]; then
    fail "自 ${last_tag} 以来代码有改动，但版本仍是 ${cargo_version}；请升版本并更新 CHANGELOG"
  fi
  highest=$(printf '%s\n%s\n' "$tag_version" "$cargo_version" | sort -V | tail -1)
  [ "$highest" = "$cargo_version" ] ||
    fail "版本 ${cargo_version} 不大于最近 tag ${last_tag}，版本号必须单调递增"
fi

echo "版本校验通过：${cargo_version}（最近 tag：${last_tag}）"
