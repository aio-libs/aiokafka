import copy
import pickle

import pytest

from aiokafka import errors

UNKNOWN_CODE = 32767


@pytest.mark.parametrize("code", [-32768, UNKNOWN_CODE])
def test_exception_for_unknown_code(code):
    error = errors.exception_for_code(code, "broker message")

    assert type(error) is errors.UnknownError
    assert error.errno == code
    assert error.args == ("broker message",)
    assert str(error) == f"[Error {code}] UnknownError: broker message"
    assert str(code) in repr(error)
    assert not error.retriable
    assert not error.invalid_metadata
    assert errors.UnknownError.errno == -1
    assert errors.exception_for_code(-1).errno == -1
    assert repr(errors.exception_for_code(-1)) == "UnknownError()"

    for copied in (copy.copy(error), pickle.loads(pickle.dumps(error))):  # noqa: S301
        assert type(copied) is errors.UnknownError
        assert copied.errno == code
        assert copied.args == error.args


@pytest.mark.parametrize(
    "error_type",
    [
        errors.OffsetOutOfRangeError,
        errors.TopicAuthorizationFailedError,
        errors.GroupAuthorizationFailedError,
        errors.TransactionalIdAuthorizationFailed,
    ],
)
def test_exception_for_code_uses_protocol_class(error_type):
    error = errors.exception_for_code(error_type.errno)

    assert type(error) is error_type
    assert error.args == ()
