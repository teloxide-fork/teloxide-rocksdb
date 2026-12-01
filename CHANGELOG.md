# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Changed
- Ported to `teloxide-fork` 0.19.1 and renamed the package to `teloxide-fork-rocksdb`; the library name is still `teloxide_rocksdb`.
- Updated to RocksDB 0.25 and Rust 1.94. Existing dialogue keys and values keep their original format.
- Moved blocking RocksDB operations off Tokio worker threads and report task failures as storage errors.

### Added
- Enumerate stored chat IDs through `Storage::keys` or `RocksDbStorage::keys`. Invalid key lengths are reported as errors.

### Fixed
- Concurrent removes no longer both succeed for the same dialogue. Read and delete failures are returned instead of panicking.

## 0.1.0 - 2023-01-24

### Added
- This project.
