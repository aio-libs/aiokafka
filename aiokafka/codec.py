import gzip
import io
import struct
import sys
import zlib

from aiokafka.errors import CorruptRecordException

if sys.version_info >= (3, 12):
    from collections.abc import Buffer
else:
    from typing_extensions import Buffer

_XERIAL_V1_HEADER = (-126, b"S", b"N", b"A", b"P", b"P", b"Y", 0, 1, 1)
_XERIAL_V1_FORMAT = "bccccccBii"
_GZIP_INPUT_CHUNK_SIZE = 64 * 1024
DEFAULT_DECOMPRESSED_BATCH_MAX_BYTES = 100 * 1024 * 1024


try:
    import cramjam
except ModuleNotFoundError as exc:
    if exc.name != "cramjam":
        raise
    _has_cramjam = False
else:
    _has_cramjam = hasattr(cramjam, "OutputLimitExceededError")

if sys.version_info >= (3, 14):
    # Although compression.zstd is optional in CPython builds, we assume it is
    # available on Python 3.14+.
    from compression import zstd

    _has_zstd = True
elif _has_cramjam:
    from cramjam import zstd

    _has_zstd = True
else:
    _has_zstd = False


def has_gzip() -> bool:
    return True


def has_snappy() -> bool:
    return _has_cramjam


def has_zstd() -> bool:
    return _has_zstd


def has_lz4() -> bool:
    return _has_cramjam


def gzip_encode(payload: Buffer, compresslevel: int | None = None) -> bytes:
    if compresslevel is None:
        compresslevel = 9

    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=compresslevel) as gzipper:
        gzipper.write(payload)

    return buf.getvalue()


def _make_output_limit_error(codec: str, limit: int) -> CorruptRecordException:
    return CorruptRecordException(f"{codec} batch exceeds {limit} decompressed bytes")


def gzip_decode(
    payload: Buffer, *, max_output_size: int = DEFAULT_DECOMPRESSED_BATCH_MAX_BYTES
) -> bytes:
    if max_output_size < 0:
        raise ValueError("max_output_size must be non-negative")
    data = memoryview(payload).cast("B")
    remaining = max_output_size
    chunks = []
    pos = 0
    while pos < len(data):
        decompressor = zlib.decompressobj(wbits=16 + zlib.MAX_WBITS)
        while not decompressor.eof:
            if pos == len(data):
                raise EOFError("Compressed file ended before the end-of-stream marker")
            # zlib copies bytes after the current member into unused_data;
            # limit the input chunk to bound that copy.
            end = min(pos + _GZIP_INPUT_CHUNK_SIZE, len(data))
            try:
                chunk = decompressor.decompress(data[pos:end], remaining + 1)
            except zlib.error as exc:
                raise gzip.BadGzipFile(str(exc)) from exc
            remaining -= len(chunk)
            if remaining < 0:
                raise _make_output_limit_error("Gzip", max_output_size)
            if chunk:
                chunks.append(chunk)
            pos = end - len(decompressor.unused_data)
        # Gzip permits zero padding after a member.
        while pos < len(data) and data[pos] == 0:
            padding_and_data = bytes(data[pos : pos + _GZIP_INPUT_CHUNK_SIZE])
            pos += len(padding_and_data) - len(padding_and_data.lstrip(b"\0"))
    return chunks[0] if len(chunks) == 1 else b"".join(chunks)


def snappy_encode(
    payload: Buffer, xerial_compatible: bool = True, xerial_blocksize: int = 32 * 1024
) -> Buffer:
    """Encodes the given data with snappy compression.

    If xerial_compatible is set then the stream is encoded in a fashion
    compatible with the xerial snappy library.

    The block size (xerial_blocksize) controls how frequent the blocking occurs
    32k is the default in the xerial library.

    The format winds up being:


        +-------------+------------+--------------+------------+--------------+
        |   Header    | Block1 len | Block1 data  | Blockn len | Blockn data  |
        +-------------+------------+--------------+------------+--------------+
        |  16 bytes   |  BE int32  | snappy bytes |  BE int32  | snappy bytes |
        +-------------+------------+--------------+------------+--------------+


    It is important to note that the blocksize is the amount of uncompressed
    data presented to snappy at each block, whereas the blocklen is the number
    of bytes that will be present in the stream; so the length will always be
    <= blocksize.

    """

    if not has_snappy():
        raise NotImplementedError("Snappy codec is not available")

    if not xerial_compatible:
        return cramjam.snappy.compress_raw(payload)

    out = io.BytesIO()
    for fmt, dat in zip(_XERIAL_V1_FORMAT, _XERIAL_V1_HEADER, strict=False):
        out.write(struct.pack("!" + fmt, dat))

    payload = memoryview(payload)
    for chunk in (
        payload[i : i + xerial_blocksize]
        for i in range(0, len(payload), xerial_blocksize)
    ):
        block = cramjam.snappy.compress_raw(chunk)
        block_size = len(block)
        out.write(struct.pack("!i", block_size))
        out.write(block)

    return out.getvalue()


def _detect_xerial_stream(payload: Buffer) -> bool:
    """Detects if the data given might have been encoded with the blocking mode
    of the xerial snappy library.

    This mode writes a magic header of the format:
        +--------+--------------+------------+---------+--------+
        | Marker | Magic String | Null / Pad | Version | Compat |
        +--------+--------------+------------+---------+--------+
        |  byte  |   c-string   |    byte    |  int32  | int32  |
        +--------+--------------+------------+---------+--------+
        |  -126  |   'SNAPPY'   |     \0     |         |        |
        +--------+--------------+------------+---------+--------+

    The pad appears to be to ensure that SNAPPY is a valid cstring
    The version is the version of this format as written by xerial,
    in the wild this is currently 1 as such we only support v1.

    Compat is there to claim the minimum supported version that
    can read a xerial block stream, presently in the wild this is
    1.
    """

    payload = memoryview(payload)
    if len(payload) >= 16:
        header = struct.unpack("!" + _XERIAL_V1_FORMAT, payload[:16])
        return header == _XERIAL_V1_HEADER
    return False


def snappy_decode(
    payload: Buffer, *, max_output_size: int = DEFAULT_DECOMPRESSED_BATCH_MAX_BYTES
) -> Buffer:
    if not has_snappy():
        raise NotImplementedError("Snappy codec is not available")

    decompress = cramjam.snappy.decompress_raw
    try:
        if not _detect_xerial_stream(payload):
            return decompress(payload, max_output_size=max_output_size)

        out = io.BytesIO()
        data = memoryview(payload)
        cursor = 16
        remaining = max_output_size
        while cursor < len(data):
            if len(data) - cursor < 4:
                raise CorruptRecordException("Incomplete Xerial Snappy block header")
            (block_size,) = struct.unpack_from("!i", data, cursor)
            cursor += 4
            end = cursor + block_size
            if block_size <= 0 or end > len(data):
                raise CorruptRecordException("Invalid Xerial Snappy block size")
            block = decompress(data[cursor:end], max_output_size=remaining)
            remaining -= out.write(block)
            cursor = end
        return out.getvalue()
    except cramjam.OutputLimitExceededError as exc:
        raise _make_output_limit_error("Snappy", max_output_size) from exc


def lz4_encode(payload: bytes, level: int = 9) -> Buffer:
    # level=9 is used by default by broker itself
    # https://cwiki.apache.org/confluence/display/KAFKA/KIP-390%3A+Support+Compression+Level
    if not has_lz4():
        raise NotImplementedError("LZ4 codec is not available")

    # Kafka broker doesn't support linked-block compression
    # https://cwiki.apache.org/confluence/display/KAFKA/KIP-57+-+Interoperable+LZ4+Framing
    compressor = cramjam.lz4.Compressor(
        level=level, content_checksum=False, block_linked=False
    )
    compressor.compress(payload)
    return compressor.finish()


def lz4_decode(
    payload: Buffer, *, max_output_size: int = DEFAULT_DECOMPRESSED_BATCH_MAX_BYTES
) -> Buffer:
    if not has_lz4():
        raise NotImplementedError("LZ4 codec is not available")

    try:
        return cramjam.lz4.decompress(payload, max_output_size=max_output_size)
    except cramjam.OutputLimitExceededError as exc:
        raise _make_output_limit_error("LZ4", max_output_size) from exc


def zstd_encode(payload: Buffer, level: int | None = None) -> Buffer:
    if not has_zstd():
        raise NotImplementedError("Zstd codec is not available")

    if level is None:
        # Default for kafka broker
        # https://cwiki.apache.org/confluence/display/KAFKA/KIP-390%3A+Support+Compression+Level
        level = 3

    return zstd.compress(payload, level=level)


def zstd_decode(
    payload: Buffer, *, max_output_size: int = DEFAULT_DECOMPRESSED_BATCH_MAX_BYTES
) -> Buffer:
    if not has_zstd():
        raise NotImplementedError("Zstd codec is not available")

    if sys.version_info >= (3, 14):
        if max_output_size < 0:
            raise ValueError("max_output_size must be non-negative")
        data = payload
        remaining = max_output_size
        chunks = []
        while True:
            decompressor = zstd.ZstdDecompressor()
            chunk = decompressor.decompress(data, max_length=remaining + 1)
            remaining -= len(chunk)
            if remaining < 0:
                raise _make_output_limit_error("Zstd", max_output_size)
            if not decompressor.eof:
                raise zstd.ZstdError(
                    "Compressed data ended before the end of the frame"
                )
            if chunk:
                chunks.append(chunk)
            data = decompressor.unused_data
            if not data:
                break
        return chunks[0] if len(chunks) == 1 else b"".join(chunks)

    try:
        return zstd.decompress(payload, max_output_size=max_output_size)
    except cramjam.OutputLimitExceededError as exc:
        raise _make_output_limit_error("Zstd", max_output_size) from exc
