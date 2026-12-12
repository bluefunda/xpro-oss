# Changelog

## [0.1.0](https://github.com/bluefunda/xpro-oss/compare/v0.0.1...v0.1.0) (2026-12-12)


### Features

* **db:** opt-in skipDuplicates so reruns and uncertain commits are safe ([#30](https://github.com/bluefunda/xpro-oss/issues/30)) ([a4fbab5](https://github.com/bluefunda/xpro-oss/commit/a4fbab57e6641aaf2bca2f7defadc7b37d047d38))
* **parser:** add required: true for mapped fields ([#24](https://github.com/bluefunda/xpro-oss/issues/24)) ([6bf3a60](https://github.com/bluefunda/xpro-oss/commit/6bf3a6021ef8d3a84d562ce83d721749332b8152)), closes [#21](https://github.com/bluefunda/xpro-oss/issues/21)
* **process:** configurable retry policy and per-batch statement timeout ([#27](https://github.com/bluefunda/xpro-oss/issues/27)) ([b1bd547](https://github.com/bluefunda/xpro-oss/commit/b1bd547fc7ab17511c739ff3099cf29f9646060c)), closes [#18](https://github.com/bluefunda/xpro-oss/issues/18)
* **process:** maxFileSize and byte-bounded batches ([#29](https://github.com/bluefunda/xpro-oss/issues/29)) ([d3e4c40](https://github.com/bluefunda/xpro-oss/commit/d3e4c402b93f530d28df36959b5b1900c882edbb)), closes [#20](https://github.com/bluefunda/xpro-oss/issues/20)
* **process:** post-commit file lifecycle (move/delete) with optional atomic claim ([#31](https://github.com/bluefunda/xpro-oss/issues/31)) ([5323a78](https://github.com/bluefunda/xpro-oss/commit/5323a78986f5d8a62fea4fd5d033869ff6f8f94c))
* **source:** include/exclude globs and minimum file age ([#28](https://github.com/bluefunda/xpro-oss/issues/28)) ([be6eaaf](https://github.com/bluefunda/xpro-oss/commit/be6eaaf99f509c0cc2b8cc4c41b67e3658d63a2a)), closes [#19](https://github.com/bluefunda/xpro-oss/issues/19)


### Bug Fixes

* **db:** fail the whole HANA batch when the connection drops mid-batch ([#25](https://github.com/bluefunda/xpro-oss/issues/25)) ([e6ca0df](https://github.com/bluefunda/xpro-oss/commit/e6ca0dfcc634a96dac5fd037bab0ac98d8b84634)), closes [#17](https://github.com/bluefunda/xpro-oss/issues/17)

## 0.0.1 (2026-10-18)


### Features

* initial open-source release ([a1cdd13](https://github.com/bluefunda/xpro-oss/commit/a1cdd13b2f20eb965672cef281626e7f255fb811))

## Changelog

This file is managed by [Release Please](https://github.com/googleapis/release-please)
and updated automatically from [Conventional Commits](https://www.conventionalcommits.org/)
on merge to `main`. Do not edit it by hand.
