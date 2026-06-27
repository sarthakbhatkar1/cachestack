# Changelog

All notable changes to CacheStack are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0] - 2026-06-28

### Added
- `MISSING` sentinel (exported from the package) and a miss-aware `get_with_ttl()`
  on every backend, so callers can tell a genuine cache miss apart from a stored `None`.
- `max_locks` option on `TieredCache` to bound the per-key stampede-protection lock table.
- `CHANGELOG.md`.

### Changed
- `None` is now a fully cacheable value. `get()` still returns `None` for a miss or a
  stored `None`; use `get_with_ttl()` or `exists()` to distinguish them. `@cached` no longer
  re-runs a function that legitimately returns `None`.
- `ttl=0` now means "no expiry" and overrides the config default, instead of silently
  inheriting it (`ttl or self._config.ttl` → `ttl if ttl is not None else self._config.ttl`).
- Serializer (de)serialization failures are now wrapped in the canonical
  `cachestack.base.SerializationError`.

### Fixed
- Windows file cache: `os.replace()` is retried with backoff so concurrent writes to the
  same key no longer raise `PermissionError` (WinError 5).
- `TieredCache` backfill now preserves the source layer's remaining TTL, so a faster layer
  can no longer outlive the value it mirrors.
- `TieredCache` per-key lock table no longer grows without bound.
- `exists()` on all backends now reports a stored `None` as present.
- Corrected GitHub repository URLs in `pyproject.toml` to the `sarthakbhatkar1` account.

### Removed
- Dead/duplicate code: unused imports in the memory backend and the duplicate
  `SerializationError` class in `cachestack.serializers`.

## [0.1.0] - 2026-03-13

### Added
- Initial release: unified async caching API across Memory, File, Redis, PostgreSQL,
  and Memcached backends.
- Tiered caching with read-through backfill and write-through / write-back strategies.
- `@cached` and `@invalidate` decorators for sync and async functions.
- Pluggable serializers (Pickle, JSON, Msgpack).
- Per-backend hit/miss/error statistics.

[Unreleased]: https://github.com/sarthakbhatkar1/cachestack/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/sarthakbhatkar1/cachestack/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/sarthakbhatkar1/cachestack/releases/tag/v0.1.0
