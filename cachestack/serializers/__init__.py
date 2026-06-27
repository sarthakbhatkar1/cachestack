"""
Pluggable serializers for CacheStack.

Each serializer converts values to and from bytes. Failures are wrapped in the
canonical SerializationError from cachestack.base so callers have a single
exception type to catch regardless of the underlying library.
"""

import json
import pickle
from abc import ABC, abstractmethod
from typing import Any

from cachestack.base import SerializationError

__all__ = [
    "SerializationError",
    "BaseSerializer",
    "PickleSerializer",
    "JsonSerializer",
    "MsgpackSerializer",
]


class BaseSerializer(ABC):
    @abstractmethod
    def dumps(self, value: Any) -> bytes: ...
    @abstractmethod
    def loads(self, data: bytes) -> Any: ...


class PickleSerializer(BaseSerializer):
    def dumps(self, value: Any) -> bytes:
        try:
            return pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)
        except Exception as e:
            raise SerializationError(f"Pickle dumps failed: {e}") from e

    def loads(self, data: bytes) -> Any:
        try:
            return pickle.loads(data)
        except Exception as e:
            raise SerializationError(f"Pickle loads failed: {e}") from e


class JsonSerializer(BaseSerializer):
    def dumps(self, value: Any) -> bytes:
        try:
            return json.dumps(value).encode("utf-8")
        except Exception as e:
            raise SerializationError(f"JSON dumps failed: {e}") from e

    def loads(self, data: bytes) -> Any:
        try:
            return json.loads(data.decode("utf-8"))
        except Exception as e:
            raise SerializationError(f"JSON loads failed: {e}") from e


class MsgpackSerializer(BaseSerializer):
    def dumps(self, value: Any) -> bytes:
        import msgpack
        try:
            return msgpack.packb(value, use_bin_type=True)
        except Exception as e:
            raise SerializationError(f"Msgpack dumps failed: {e}") from e

    def loads(self, data: bytes) -> Any:
        import msgpack
        try:
            return msgpack.unpackb(data, raw=False)
        except Exception as e:
            raise SerializationError(f"Msgpack loads failed: {e}") from e
