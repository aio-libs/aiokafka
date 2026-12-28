import copy
import pickle
from unittest import mock

import pytest

from aiokafka import client_errors, errors
from aiokafka.admin.client import AIOKafkaAdminClient
from aiokafka.conn import AIOKafkaConnection
from aiokafka.consumer import errors as consumer_errors
from aiokafka.consumer.fetcher import Fetcher
from aiokafka.consumer.group_coordinator import GroupCoordinator
from aiokafka.producer.sender import SendProduceReqHandler
from aiokafka.protocol.admin import SaslHandShakeResponse_v0
from aiokafka.protocol.commit import OffsetFetchResponse_v0
from aiokafka.protocol.offset import OffsetResponse_v1
from aiokafka.protocol.produce import ProduceResponse_v4
from aiokafka.structs import TopicPartition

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


def test_exception_for_known_code():
    for code, error_type in errors.kafka_errors.items():
        error = errors.exception_for_code(code)
        assert type(error) is error_type
        assert error.errno == code
        assert error.args == ()
        assert error.retriable == error_type.retriable
        assert error.invalid_metadata == error_type.invalid_metadata


def test_structured_offset_errors():
    partition = TopicPartition("topic", 0)
    offsets = {partition: 42}

    error = consumer_errors.OffsetOutOfRangeError(offsets)
    assert isinstance(error, errors.OffsetOutOfRangeError)
    assert error.args == (offsets,)
    assert error.offsets == offsets
    assert copy.copy(error).offsets == offsets
    assert type(errors.exception_for_code(1)) is errors.OffsetOutOfRangeError

    error = consumer_errors.NoOffsetForPartitionError(partition)
    assert isinstance(error, errors.NoOffsetForPartitionError)
    assert error.args == (partition,)
    assert error.partitions == {partition}


@pytest.mark.parametrize("topics", ["topic", {"topic", "other"}])
def test_structured_topic_authorization_error(topics):
    error = client_errors.TopicAuthorizationFailedError(topics)
    assert isinstance(error, errors.TopicAuthorizationFailedError)
    assert error.args == (topics,)
    assert error.unauthorized_topics == (
        {topics} if isinstance(topics, str) else topics
    )
    assert type(errors.exception_for_code(29)) is errors.TopicAuthorizationFailedError


def test_structured_group_and_transaction_authorization_errors():
    group_error = client_errors.GroupAuthorizationFailedError("group")
    assert isinstance(group_error, errors.GroupAuthorizationFailedError)
    assert group_error.args == ("group",)
    assert group_error.group_id == "group"

    txn_error = client_errors.TransactionalIdAuthorizationFailed("transaction")
    assert isinstance(txn_error, errors.TransactionalIdAuthorizationFailed)
    assert txn_error.args == ("transaction",)
    assert txn_error.transactional_id == "transaction"

    for error in (group_error, txn_error):
        assert copy.copy(error).args == error.args


@pytest.mark.parametrize(
    ("code", "error_type"),
    [
        (UNKNOWN_CODE, errors.UnknownError),
        (33, errors.UnsupportedSaslMechanismError),
        (34, errors.IllegalSaslStateError),
    ],
)
async def test_sasl_handshake_error(code, error_type):
    conn = AIOKafkaConnection(
        "localhost", 9092, security_protocol="SASL_PLAINTEXT", sasl_mechanism="PLAIN"
    )
    conn.send = mock.AsyncMock(
        return_value=SaslHandShakeResponse_v0(code, ["GSSAPI", "SCRAM-SHA-256"])
    )
    conn.close = mock.Mock()

    with pytest.raises(error_type) as caught:
        await conn._do_sasl_handshake()

    assert caught.value.errno == code
    assert caught.value.args == (
        (
            "SASL handshake failed with broker localhost:9092 using security protocol "
            "SASL_PLAINTEXT, client mechanism 'PLAIN', "
            "enabled mechanisms are ['GSSAPI', 'SCRAM-SHA-256']"
        ),
    )
    assert conn.close.call_args.kwargs["exc"] is caught.value


async def test_unknown_list_offsets_error():
    fetcher = mock.Mock()
    response = OffsetResponse_v1([("topic", [(0, UNKNOWN_CODE, 0, 0)])])
    fetcher._client.send = mock.AsyncMock(return_value=response)

    with pytest.raises(errors.UnknownError) as caught:
        await Fetcher._proc_offset_request(fetcher, 0, {"topic": [(0, 0)]})

    assert caught.value.errno == UNKNOWN_CODE
    assert caught.value.args == (TopicPartition("topic", 0),)


async def test_admin_offset_fetch_uses_partition_error_code():
    admin = mock.Mock()
    admin._send_request = mock.AsyncMock(
        return_value=OffsetFetchResponse_v0([("topic", [(0, -1, "", UNKNOWN_CODE)])])
    )

    with pytest.raises(errors.UnknownError) as caught:
        await AIOKafkaAdminClient.list_consumer_group_offsets(
            admin, "group", group_coordinator_id=0
        )

    assert caught.value.errno == UNKNOWN_CODE
    assert caught.value.args == ("Unable to get offset info for topic and 0",)


async def test_unknown_heartbeat_error():
    coordinator = mock.Mock(group_id="group", generation=1, member_id="member")
    coordinator._send_req = mock.AsyncMock(
        return_value=mock.Mock(error_code=UNKNOWN_CODE)
    )

    with pytest.raises(errors.KafkaError) as caught:
        await GroupCoordinator._do_heartbeat(coordinator)

    assert str(UNKNOWN_CODE) in str(caught.value)
    assert isinstance(caught.value.__cause__, errors.UnknownError)
    assert caught.value.__cause__.errno == UNKNOWN_CODE


@pytest.mark.parametrize("code", [UNKNOWN_CODE, 29])
def test_produce_response_error(code):
    sender = mock.Mock()
    tp = TopicPartition("topic", 0)
    batch = mock.Mock()
    handler = SendProduceReqHandler(sender, {tp: batch})
    response = ProduceResponse_v4(
        throttle_time_ms=0, topics=[("topic", [(0, code, 0, -1)])]
    )

    handler.handle_response(response)

    error = batch.failure.call_args.kwargs["exception"]
    assert error.errno == code
    if code == UNKNOWN_CODE:
        assert isinstance(error, errors.UnknownError)
        assert error.args == ()
    else:
        assert isinstance(error, errors.TopicAuthorizationFailedError)
        assert error.unauthorized_topics == {"topic"}
        assert error.args == ("topic",)
