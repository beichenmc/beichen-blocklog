# beichen-blocklog

Independent Rust/WASM block-logging and rollback plugin for BeichenMC with CoreProtect-compatible `/co` commands, `BCP1` columnar DEFLATE segments, and adaptive Bloom indexes.

Target runtime: **BeichenMC `v0.2.0-mc26.3`** (`beichenmc:plugin` WIT / `wasm32-wasip2`).

## Build

```bash
rustup target add wasm32-wasip2
cargo build --release -p blocklog --target wasm32-wasip2
```

Output component: `target/wasm32-wasip2/release/blocklog.wasm`

### Host unit tests (`blocklog-core`)

```bash
cargo test --target x86_64-unknown-linux-gnu -p blocklog-core
```

## Interoperability Notice

This is an independent Rust implementation built for BeichenMC. No upstream source code is copied or bundled. Not affiliated with or endorsed by CoreProtect or its authors.

## License

MIT License (see `LICENSE`).
