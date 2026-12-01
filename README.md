# `teloxide-fork-rocksdb`

Persistent [RocksDB] dialogue storage for [`teloxide-fork`] 0.19. The Rust crate
name is still `teloxide_rocksdb`.

```toml
[dependencies]
teloxide = { package = "teloxide-fork", version = "0.19", default-features = false }
teloxide_rocksdb = { package = "teloxide-fork-rocksdb", version = "0.1.0" }
```

Open the storage on a Tokio runtime with
`RocksDbStorage::open("dialogues.db", Json, None).await`, where `Json` is
`teloxide::dispatching::dialogue::serializer::Json`. The returned storage
implements teloxide's `Storage<D>` and exposes `keys()` to list stored chat IDs
without choosing a dialogue type.

Existing databases keep the same record format: an 8-byte little-endian
signed chat ID as the key and the serializer's bytes as the value. Reopen the
database with the same serializer and compatible dialogue types. Back up the
database before upgrading RocksDB; record compatibility does not guarantee
that an older RocksDB build can reopen files written after upgrading.

Building requires Rust 1.94 or newer, a C++ toolchain, and libclang for bindgen
(`build-essential` and `libclang-dev` on Ubuntu).

[RocksDB]: https://rocksdb.org/
[`teloxide-fork`]: https://github.com/teloxide-fork/teloxide
