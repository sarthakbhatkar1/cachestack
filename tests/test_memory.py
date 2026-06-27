"""Tests for MemoryBackend."""

import asyncio
import pytest

from cachestack import MemoryBackend, MemoryConfig


@pytest.mark.asyncio
async def test_set_and_get(memory_cache):
    await memory_cache.set("key1", "value1")
    result = await memory_cache.get("key1")
    assert result == "value1"


@pytest.mark.asyncio
async def test_get_missing_key(memory_cache):
    result = await memory_cache.get("nonexistent")
    assert result is None


@pytest.mark.asyncio
async def test_delete(memory_cache):
    await memory_cache.set("key1", "value1")
    await memory_cache.delete("key1")
    result = await memory_cache.get("key1")
    assert result is None


@pytest.mark.asyncio
async def test_exists(memory_cache):
    await memory_cache.set("key1", "value1")
    assert await memory_cache.exists("key1") is True
    assert await memory_cache.exists("missing") is False


@pytest.mark.asyncio
async def test_clear(memory_cache):
    await memory_cache.set("a", 1)
    await memory_cache.set("b", 2)
    await memory_cache.clear()
    assert await memory_cache.get("a") is None
    assert await memory_cache.get("b") is None


@pytest.mark.asyncio
async def test_ttl_expiry():
    cache = MemoryBackend(MemoryConfig(policy="lru", maxsize=128))
    await cache.set("key", "value", ttl=1)
    result = await cache.get("key")
    assert result == "value"
    await asyncio.sleep(1.1)
    result = await cache.get("key")
    assert result is None


@pytest.mark.asyncio
async def test_get_many(memory_cache):
    await memory_cache.set("a", 1)
    await memory_cache.set("b", 2)
    result = await memory_cache.get_many(["a", "b", "c"])
    assert result["a"] == 1
    assert result["b"] == 2
    assert result["c"] is None


@pytest.mark.asyncio
async def test_set_many(memory_cache):
    await memory_cache.set_many([("x", 10, None), ("y", 20, None)])
    assert await memory_cache.get("x") == 10
    assert await memory_cache.get("y") == 20


@pytest.mark.asyncio
async def test_lru_eviction():
    cache = MemoryBackend(MemoryConfig(policy="lru", maxsize=3))
    await cache.set("a", 1)
    await cache.set("b", 2)
    await cache.set("c", 3)
    # Access 'a' to make 'b' the LRU
    await cache.get("a")
    await cache.get("c")
    # Add a 4th item - 'b' should be evicted
    await cache.set("d", 4)
    result_b = await cache.get("b")
    assert result_b is None


@pytest.mark.asyncio
async def test_none_is_a_real_value(memory_cache):
    """A stored None must be a hit, distinguishable from a miss."""
    await memory_cache.set("k", None)
    assert await memory_cache.get("k") is None
    assert await memory_cache.exists("k") is True
    assert await memory_cache.exists("never_set") is False


@pytest.mark.asyncio
async def test_get_with_ttl_distinguishes_miss_from_none(memory_cache):
    from cachestack import MISSING

    await memory_cache.set("stored_none", None)
    value, _ = await memory_cache.get_with_ttl("stored_none")
    assert value is None  # hit holding None

    value, _ = await memory_cache.get_with_ttl("absent")
    assert value is MISSING  # genuine miss


@pytest.mark.asyncio
async def test_ttl_zero_means_no_expiry_not_default():
    """ttl=0 must not silently inherit the config default TTL."""
    cache = MemoryBackend(MemoryConfig(policy="lru", maxsize=128, ttl=1))
    await cache.set("k", "v", ttl=0)  # explicit 0 overrides the 1s default
    await asyncio.sleep(1.2)
    assert await cache.get("k") == "v"  # still present: 0 == no expiry


@pytest.mark.asyncio
async def test_stats(memory_cache):
    await memory_cache.set("k", "v")
    await memory_cache.get("k")
    await memory_cache.get("missing")
    stats = await memory_cache.stats()
    assert stats["backend"] == "memory"
    assert stats["hits"] >= 1
    assert stats["misses"] >= 1


@pytest.mark.asyncio
async def test_thread_safety():
    cache = MemoryBackend(MemoryConfig(maxsize=1000))

    async def writer(n):
        for i in range(50):
            await cache.set(f"key-{n}-{i}", i)

    async def reader(n):
        for i in range(50):
            await cache.get(f"key-{n}-{i}")

    await asyncio.gather(*[writer(i) for i in range(5)], *[reader(i) for i in range(5)])
    stats = await cache.stats()
    assert stats["errors"] == 0
