# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Changed
- Ported to the upcoming `teloxide-fork` 0.20 and renamed the package to `teloxide-fork-rocksdb`; the library name is still `teloxide_rocksdb`.
- Updated to RocksDB 0.25 and Rust 1.94. Existing dialogue keys and values keep their original format.
- Moved blocking RocksDB operations off Tokio worker threads and report task failures as storage errors.

### Added
- Enumerate ordinary and business dialogue keys through `StorageKeys::keys` or `RocksDbStorage::keys`. Malformed keys are reported as errors.
- Atomically initialize dialogue state or optionally reset an incompatible value without overwriting concurrent updates.

### Fixed
- Concurrent removes no longer both succeed for the same dialogue. Read and delete failures are returned instead of panicking.

## 0.1.0 - 2023-01-24

### Added
- This project.
