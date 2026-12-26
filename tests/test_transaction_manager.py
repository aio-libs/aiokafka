import pytest

from aiokafka.errors import KafkaError
from aiokafka.producer.transaction_manager import TransactionManager
from aiokafka.structs import TopicPartition

NO_PRODUCER_ID = -1
NO_PRODUCER_EPOCH = -1


@pytest.fixture
async def txn_manager():
    return TransactionManager("txn_id", 20000)


def test_txn_manager(txn_manager):
    assert txn_manager._pid_and_epoch.pid == NO_PRODUCER_ID
    assert txn_manager._pid_and_epoch.epoch == NO_PRODUCER_EPOCH
    assert not txn_manager._sequence_numbers
    assert not txn_manager.has_pid()

    txn_manager.set_pid_and_epoch(123, 321)
    assert txn_manager._pid_and_epoch.pid == 123
    assert txn_manager._pid_and_epoch.epoch == 321
    assert not txn_manager._sequence_numbers
    assert txn_manager.has_pid()

    tp1 = TopicPartition("topic", 1)
    tp2 = TopicPartition("topic", 2)

    assert txn_manager.sequence_number(tp1) == 0
    txn_manager.increment_sequence_number(tp1, 1)
    assert txn_manager.sequence_number(tp1) == 1

    # Changing one sequence_number does not change other
    assert txn_manager.sequence_number(tp2) == 0
    txn_manager.increment_sequence_number(tp2, 33)
    assert txn_manager.sequence_number(tp2) == 33
    assert txn_manager.sequence_number(tp1) == 1

    # sequence number should wrap around 32 bit signed integers
    txn_manager.increment_sequence_number(tp1, 2**32 - 5)
    assert txn_manager.sequence_number(tp1) == -4


async def test_fatal_error_without_a_started_transaction():
    # An idempotent-only producer (``enable_idempotence=True`` and no
    # ``transactional_id``) has a manager, but ``begin_transaction()`` is
    # never called for it, so there is no transaction waiter to fail.
    txn_manager = TransactionManager(None, 20000)
    assert txn_manager._transaction_waiter is None

    txn_manager.fatal_error(KafkaError("Unexpected error during batch delivery"))

    assert txn_manager.is_fatal_error()
    assert txn_manager._transaction_waiter is None


async def test_fatal_error_still_fails_a_started_transaction(txn_manager):
    txn_manager.set_pid_and_epoch(123, 321)
    txn_manager.begin_transaction()
    waiter = txn_manager._transaction_waiter

    exc = KafkaError("Unexpected error during batch delivery")
    txn_manager.fatal_error(exc)

    assert txn_manager.is_fatal_error()
    assert waiter.exception() is exc
