from aiokafka import errors

__all__ = ["RecordDecodeError"]


# This inheritance is solely for compatibility with earlier versions, which
# raised CorruptRecordException during local record decoding.
class RecordDecodeError(errors.CorruptRecordException):
    """Corruption detected locally while validating or decoding a record."""

    retriable = False
