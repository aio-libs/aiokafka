import importlib
import struct
import sys
from collections.abc import Callable
from functools import partial
from typing import Protocol

import pytest

from aiokafka import codec as codecs
from aiokafka.codec import (
    gzip_decode,
    gzip_encode,
    has_lz4,
    has_snappy,
    has_zstd,
    lz4_decode,
    lz4_encode,
    snappy_decode,
    snappy_encode,
    zstd_decode,
    zstd_encode,
)
from aiokafka.errors import CorruptRecordException

from ._testutil import random_string

if sys.version_info >= (3, 12):
    from collections.abc import Buffer
else:
    from typing_extensions import Buffer


class Decoder(Protocol):
    def __call__(self, data: Buffer, /, *, max_output_size: int) -> Buffer: ...


@pytest.mark.parametrize(
    "encode,decode",
    [
        (gzip_encode, gzip_decode),
        pytest.param(
            snappy_encode,
            snappy_decode,
            marks=pytest.mark.skipif(not has_snappy(), reason="Snappy not available"),
            id="xerial-snappy",
        ),
        pytest.param(
            partial(snappy_encode, xerial_compatible=False),
            snappy_decode,
            marks=pytest.mark.skipif(not has_snappy(), reason="Snappy not available"),
            id="raw-snappy",
        ),
        pytest.param(
            lz4_encode,
            lz4_decode,
            marks=pytest.mark.skipif(not has_lz4(), reason="LZ4 not available"),
        ),
        pytest.param(
            zstd_encode,
            zstd_decode,
            marks=pytest.mark.skipif(not has_zstd(), reason="Zstd not available"),
        ),
    ],
)
def test_decompressed_batch_size_limit(
    encode: Callable[[bytes], Buffer], decode: Decoder
) -> None:
    # Xerial Snappy splits the 48,000 bytes into two blocks, so this also
    # checks that the limit applies to their combined decompressed size.
    data = b"hello Kafka\n" * 4000
    compressed = encode(data)

    assert bytes(decode(compressed, max_output_size=len(data))) == data
    with pytest.raises(CorruptRecordException, match="decompressed bytes"):
        decode(compressed, max_output_size=len(data) - 1)


def test_gzip_limit_counts_all_members() -> None:
    compressed = gzip_encode(b"hello") + b"\0" + gzip_encode(b" Kafka")

    assert gzip_decode(compressed, max_output_size=11) == b"hello Kafka"
    with pytest.raises(CorruptRecordException, match="decompressed bytes"):
        gzip_decode(compressed, max_output_size=10)


@pytest.mark.skipif(sys.version_info < (3, 14), reason="Uses stdlib Zstd")
def test_zstd_limit_counts_all_frames() -> None:
    compressed = bytes(zstd_encode(b"hello")) + bytes(zstd_encode(b" Kafka"))

    assert bytes(zstd_decode(compressed, max_output_size=11)) == b"hello Kafka"
    with pytest.raises(CorruptRecordException, match="decompressed bytes"):
        zstd_decode(compressed, max_output_size=10)


@pytest.mark.skipif(sys.version_info < (3, 14), reason="Uses stdlib Zstd")
def test_truncated_zstd_frame() -> None:
    zstd = importlib.import_module("compression.zstd")
    compressed = bytes(zstd_encode(b"hello Kafka"))
    with pytest.raises(zstd.ZstdError, match="before the end of the frame"):
        zstd_decode(compressed[:-1])


def test_gzip() -> None:
    for _ in range(1000):
        b1 = random_string(100)
        b2 = gzip_decode(gzip_encode(b1))
        assert b1 == b2


@pytest.mark.skipif(not has_snappy(), reason="Snappy not available")
@pytest.mark.parametrize("xerial_compatible", [True, False])
def test_snappy(xerial_compatible: bool) -> None:
    for _ in range(1000):
        b1 = random_string(100)
        b2 = bytes(
            snappy_decode(snappy_encode(b1, xerial_compatible=xerial_compatible))
        )
        assert b1 == b2


@pytest.mark.skipif(not has_snappy(), reason="Snappy not available")
@pytest.mark.parametrize("xerial_compatible", [True, False])
def test_snappy_empty(xerial_compatible: bool) -> None:
    assert (
        bytes(snappy_decode(snappy_encode(b"", xerial_compatible=xerial_compatible)))
        == b""
    )


@pytest.mark.skipif(not has_snappy(), reason="Snappy not available")
def test_snappy_detect_xerial() -> None:
    _detect_xerial_stream = codecs._detect_xerial_stream

    header = b"\x82SNAPPY\x00\x00\x00\x00\x01\x00\x00\x00\x01Some extra bytes"
    false_header = b"\x01SNAPPY\x00\x00\x00\x01\x00\x00\x00\x01"
    default_snappy = snappy_encode(b"foobar" * 50)
    random_snappy = bytes(snappy_encode(b"SNAPPY" * 50, xerial_compatible=False))
    short_data = b"\x01\x02\x03\x04"

    assert _detect_xerial_stream(header) is True
    assert _detect_xerial_stream(header[:16]) is True
    assert _detect_xerial_stream(header[:15]) is False
    assert _detect_xerial_stream(b"") is False
    assert _detect_xerial_stream(b"\x00") is False
    assert _detect_xerial_stream(false_header) is False
    assert _detect_xerial_stream(default_snappy) is True
    assert _detect_xerial_stream(random_snappy) is False
    assert _detect_xerial_stream(short_data) is False


@pytest.mark.skipif(not has_snappy(), reason="Snappy not available")
def test_snappy_decode_xerial() -> None:
    header = b"\x82SNAPPY\x00\x00\x00\x00\x01\x00\x00\x00\x01"
    random_snappy = bytes(snappy_encode(b"SNAPPY" * 50, xerial_compatible=False))
    block_len = len(random_snappy)
    random_snappy2 = bytes(snappy_encode(b"XERIAL" * 50, xerial_compatible=False))
    block_len2 = len(random_snappy2)

    to_test = (
        header
        + struct.pack("!i", block_len)
        + random_snappy
        + struct.pack("!i", block_len2)
        + random_snappy2
    )
    assert bytes(snappy_decode(to_test)) == (b"SNAPPY" * 50) + (b"XERIAL" * 50)


@pytest.mark.skipif(not has_snappy(), reason="Snappy not available")
@pytest.mark.parametrize(
    "block",
    [
        b"\x00",  # Incomplete length header.
        struct.pack("!i", 0),  # Zero length.
        struct.pack("!i", -1),  # Negative length.
        struct.pack("!i", 2) + b"\x00",  # Length exceeds available data.
    ],
)
def test_invalid_xerial_snappy_block(block: bytes) -> None:
    header = b"\x82SNAPPY\x00\x00\x00\x00\x01\x00\x00\x00\x01"
    with pytest.raises(CorruptRecordException):
        snappy_decode(header + block)


@pytest.mark.skipif(not has_snappy(), reason="Snappy not available")
def test_snappy_encode_xerial() -> None:
    to_ensure = (
        b"\x82SNAPPY\x00\x00\x00\x00\x01\x00\x00\x00\x01"
        b"\x00\x00\x00\x18\xac\x02\x14SNAPPY\xfe\x06\x00\xfe\x06\x00\xfe\x06\x00"
        b"\xfe\x06\x00\x96\x06\x00\x00\x00\x00\x18\xac\x02"
        b"\x14XERIAL\xfe\x06\x00\xfe\x06\x00\xfe\x06\x00\xfe\x06\x00\x96\x06\x00"
    )

    to_test = (b"SNAPPY" * 50) + (b"XERIAL" * 50)

    compressed = snappy_encode(to_test, xerial_compatible=True, xerial_blocksize=300)
    assert bytes(compressed) == to_ensure


@pytest.mark.skipif(not has_lz4(), reason="LZ4 not available")
def test_lz4() -> None:
    for _ in range(1000):
        b1 = random_string(100)
        b2 = bytes(lz4_decode(lz4_encode(b1)))
        assert len(b1) == len(b2)
        assert b1 == b2


@pytest.mark.skipif(not has_lz4(), reason="LZ4 not available")
def test_lz4_incremental() -> None:
    for _ in range(1000):
        # lz4 max single block size is 4MB
        # make sure we test with multiple-blocks
        b1 = random_string(100) * 50000
        b2 = bytes(lz4_decode(lz4_encode(b1)))
        assert len(b1) == len(b2)
        assert b1 == b2


@pytest.mark.skipif(not has_zstd(), reason="Zstd not available")
def test_zstd() -> None:
    for _ in range(1000):
        b1 = random_string(100)
        b2 = bytes(zstd_decode(zstd_encode(b1)))
        assert b1 == b2
