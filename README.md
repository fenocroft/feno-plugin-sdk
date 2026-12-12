# FenoCroft plugin SDK

Write a stdio MCP server with ordinary tools, a bidirectional chat channel, SEP-3415 events, or tools plus events. See [API.md](API.md) for trait implementations, cursor handling, and testing, and [schemas/](schemas/) for the language-independent contracts.

```toml
[dependencies]
feno-plugin-sdk = { git = "https://github.com/fenocroft/feno-plugin-sdk.git", tag = "v0.1.0" }
```

Use `handle_tools_json` before loading credentials to support offline schema inspection. Keep secrets in the host process. The SDK writes logs to stderr and reserves stdout for JSON-RPC.

Run `cargo test --locked` and `cargo clippy --locked --all-targets -- -D warnings` from this directory. The [organization release workflow](https://github.com/fenocroft/.github) packages standalone servers and submits schema snapshots to the [catalog](https://github.com/fenocroft/feno-plugins).
