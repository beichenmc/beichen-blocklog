# Beichen BlockLog

Native Blood audit logging plugin for BeichenMC with bounded block, container, entity, chat, and session history plus rollback.

**v1.0.0-alpha.1 · BeichenMC v1.0.0-alpha.1 · Linux x86_64 · MIT**

Records block breaks/placements, container clicks, entity kills, interactions, chat, and player sessions in a bounded reload-persistent journal with chunk-indexed lookup and undoable rollback/restore.

Commands: `/co` (`/core`) with `inspect`, `lookup`, `near`, `rollback`, `restore`, `undo`, `purge t:<duration>`, `tp <x> <y> <z>`, `status`, `version`, `reload`, and `help`.

Native package: `xb_blocklog` (live-reloadable, `caps: []`).

## Install

Download `xb_blocklog.so` and `SHA256SUMS` from the [alpha release](https://github.com/beichenmc/beichen-blocklog/releases/tag/v1.0.0-alpha.1). Run `sha256sum -c SHA256SUMS` in the download directory. With the server stopped, copy the verified libraries into `plugins/` and start BeichenMC with `--plugin-dir ./plugins`. Replace files with the same names rather than loading duplicate copies.

Native plugins run in the server process. Only load trusted code. Back up your data and test in a separate server directory before migrating; this alpha does not guarantee feature or data compatibility with [Rust/WASM v0.5](https://github.com/beichenmc/beichen-blocklog/tree/rust-v0.5).

## Build and test

Install [Blood 0.0.23](https://github.com/anomalyco/blood/releases/tag/v0.0.23), Clang 16+ and GNU binutils. From the repository root:

```sh
./build.sh
```

This checks and tests the workspace, then writes the native libraries and checksums to `dist/`. The [BeichenMC SDK snapshot](https://github.com/beichenmc/beichenmc/tree/e2c9d90a37ef1d018fd225722fb59e318aa90fee/pkg/xb_api) is included in `vendor/` with `xb_math`. No engine checkout or Rust toolchain is required.

## Interoperability Notice

This is an independent Blood implementation for BeichenMC. No third-party plugin source is bundled. Command and protocol names identify compatibility only; no affiliation or endorsement is implied.
