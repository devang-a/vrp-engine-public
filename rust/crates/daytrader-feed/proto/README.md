# Upstox Market Data Feed V3 schema

Vendored from the official schema linked by the
[Upstox WebSocket v3 documentation](https://upstox.com/developer/api-documentation/v3/get-market-data-feed/):

https://assets.upstox.com/feed/market-data-feed/v3/MarketDataFeed.proto

Retrieved 2026-11-23. SHA-256:
`3e1c939dce2c83a3fef91405c5ca268dfa089aae973319f56685f12a5afcf612`.

`build.rs` generates Rust types with Prost and a vendored protoc binary, so builds
do not fetch the schema or require a system protoc. Preserve the raw Protobuf
archive when updating this file; unknown fields in an older decoder remain in
the original bytes for future reprocessing.
