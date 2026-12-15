fn main() {
    let protoc = protoc_bin_vendored::protoc_bin_path().expect("vendored protoc");
    prost_build::Config::new()
        .protoc_executable(protoc)
        .compile_protos(&["proto/MarketDataFeed.proto"], &["proto"])
        .expect("compile pinned Upstox v3 schema");
    println!("cargo:rerun-if-changed=proto/MarketDataFeed.proto");
}
