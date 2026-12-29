import copy
import pickle

import pytest

from aiokafka import errors

UNKNOWN_CODE = 32767


@pytest.mark.parametrize(
    ("code", "error_type"),
    [
        (-32768, errors.UnrecognizedBrokerError),
        (-1, errors.UnknownError),
        (UNKNOWN_CODE, errors.UnrecognizedBrokerError),
    ],
)
@pytest.mark.parametrize("message", [None, "", "broker message"])
def test_exception_for_unknown_code(code, error_type, message):
    error = errors.exception_for_code(code, message)

    assert type(error) is error_type
    assert isinstance(error, errors.UnknownError)
    assert error.errno == code
    expected = f"[Error {code}] {error_type.__name__}"
    if message is not None:
        expected += f": {message}"
    assert str(error) == expected
    if error_type is errors.UnrecognizedBrokerError:
        assert str(code) in repr(error)
    assert not error.retriable
    assert not error.invalid_metadata
    assert errors.UnknownError.errno == -1

    for copied in (copy.copy(error), pickle.loads(pickle.dumps(error))):  # noqa: S301
        assert type(copied) is error_type
        assert copied.errno == code
        assert str(copied) == expected


@pytest.mark.parametrize(
    "error_type",
    [
        errors.OffsetOutOfRangeError,
        errors.CorruptRecordException,
        errors.ReplicaNotAvailableError,
        errors.NetworkException,
        errors.TopicAuthorizationFailedError,
        errors.GroupAuthorizationFailedError,
        errors.InvalidProducerEpoch,
        errors.ConcurrentTransactions,
        errors.TransactionalIdAuthorizationFailed,
        errors.FetchSessionIdNotFound,
        errors.InvalidFetchSessionEpoch,
        errors.ListenerNotFound,
        errors.ProducerFenced,
    ],
)
def test_exception_for_code_uses_protocol_class(error_type):
    error = errors.exception_for_code(error_type.errno)

    assert type(error) is error_type
