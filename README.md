# `teloxide-fork-rocksdb`

Persistent [RocksDB] dialogue storage for the upcoming [`teloxide-fork`] 0.20
(unreleased). The Rust crate name is still `teloxide_rocksdb`.

```toml
[dependencies]
teloxide = { package = "teloxide-fork", version = "0.20", default-features = false }
teloxide_rocksdb = { package = "teloxide-fork-rocksdb", version = "0.1.0" }
```

Open the storage on a Tokio runtime with
`RocksDbStorage::open("dialogues.db", Json, None).await`, where `Json` is
`teloxide::dispatching::dialogue::serializer::Json`. The returned storage
implements teloxide's `Storage<D>` and exposes `keys()` (also through
`StorageKeys`) to list ordinary and business dialogue keys without choosing a
dialogue type.

Ordinary dialogue keys retain their original format: an 8-byte signed
little-endian chat ID. Business dialogue keys are `0x01`, then the same 8-byte
chat ID, then the UTF-8 business connection ID (no terminator or length prefix).
Business keys are at least 9 bytes, so they cannot collide with ordinary keys.
Values remain the serializer's bytes. Reopen the database with the same
serializer and compatible dialogue types. Back up the
database before upgrading RocksDB; record compatibility does not guarantee
that an older RocksDB build can reopen files written after upgrading.

Until 0.20 is published, validating this branch requires a local Cargo patch to
a `teloxide-fork` checkout declaring version 0.20.0. Regenerate `Cargo.lock`
against crates.io after publication before running CI with `--locked`.

Building requires Rust 1.94 or newer, a C++ toolchain, and libclang for bindgen
(`build-essential` and `libclang-dev` on Ubuntu).

[RocksDB]: https://rocksdb.org/
[`teloxide-fork`]: https://github.com/teloxide-fork/teloxide
