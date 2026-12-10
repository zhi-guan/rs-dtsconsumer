# vendor/

## rdkafka-sys 4.11.1+2.16.0 (librdkafka 2.16.0), patched

Copied from crates.io, used through `[patch.crates-io]` in `Cargo.toml`.

**Why**: Aliyun DTS (the Kafka-protocol endpoint of a DTS subscription) answers the
ApiVersion request with `Metadata 0..63`, while everything else it advertises matches
Kafka 1.0. librdkafka therefore sends `MetadataRequest v13` right after SASL succeeds and
DTS closes the connection ("Disconnected ... after N ms in state UP"), which ends in
`AllBrokersDown` and the consumer never starts. The Java kafka-clients used by the
original consumer sends an old Metadata version and is not affected.

**Patch** (the only code change): `librdkafka/src/rdkafka_request.c`,
`metadata_max_version` 13 → 5 (Kafka 1.0 maximum; still includes `cluster_id`, which the
cluster-switch check needs). Search for `rs-dtsconsumer patch`.

**Removed** to keep the repo small (not used by `build.rs`, which only runs `./configure`
and `make -C src librdkafka.a`): `librdkafka/{tests,packaging,examples,win32,src-cpp,
.semaphore,.github,debian}`, `Doxyfile`, `INTRODUCTION.md`, cargo registry marker files.

**Upgrading**: copy the new rdkafka-sys from `~/.cargo/registry/src/*/`, delete the same
directories, re-apply the one-line patch, then run `examples/probe.rs` against a real DTS
subscription (`cargo run --release --example probe -- <config>` must print `RESULT: Ok`).
