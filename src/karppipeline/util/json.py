from typing import Any, BinaryIO
from pydantic_core import from_json, to_json

from karppipeline.common import Map


def dump(obj: object, fp: BinaryIO, pretty=False):
    fp.write(_dumps(obj, pretty=pretty))


def dumps(obj: object, pretty=False) -> str:
    return _dumps(obj, pretty).decode()


def load(fp: BinaryIO) -> Map:
    data = fp.read()
    return loads(data)


def loads(data: str | bytes) -> Map:
    return from_json(data)


def load_array(data: bytes) -> list[Any]:
    return from_json(data)


def _dumps(obj: object, pretty=False) -> bytes:
    if pretty:
        return to_json(obj, indent=2)
    return to_json(obj)


def dump_with_newline(obj: object, fp: BinaryIO) -> None:
    """
    Dump and write directory to fp, with a trailing newline (JSONL)
    """
    fp.write(to_json(obj) + b"\n")
