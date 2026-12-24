import asyncio
import contextlib
import unittest
from unittest import mock

import pytest

from aiokafka.client import AIOKafkaClient
from aiokafka.consumer.fetcher import (
    READ_COMMITTED,
    READ_UNCOMMITTED,
    ConsumerRecord,
    Fetcher,
    FetchError,
    FetchResult,
    OffsetResetStrategy,
    PartitionRecords,
)
from aiokafka.consumer.subscription_state import SubscriptionState
from aiokafka.errors import (
    KafkaTimeoutError,
    NotLeaderForPartitionError,
    OffsetOutOfRangeError,
    TopicAuthorizationFailedError,
    UnknownError,
    UnknownTopicOrPartitionError,
)
from aiokafka.protocol.fetch import FetchRequest_v0 as FetchRequest
from aiokafka.protocol.fetch import FetchResponse_v0 as FetchResponse
from aiokafka.protocol.offset import OffsetResponse_v1
from aiokafka.record.default_records import (
    # NB: test_solitary_abort_marker relies on implementation details
    _DefaultRecordBatchBuilderPy as DefaultRecordBatchBuilder,
)
from aiokafka.record.memory_records import MemoryRecords
from aiokafka.structs import OffsetAndMetadata, OffsetAndTimestamp, TopicPartition

from ._testutil import run_until_complete


def test_offset_reset_strategy():
    assert OffsetResetStrategy.from_str("latest") == OffsetResetStrategy.LATEST
    assert OffsetResetStrategy.from_str("earliest") == OffsetResetStrategy.EARLIEST
    assert OffsetResetStrategy.from_str("none") == OffsetResetStrategy.NONE
    assert OffsetResetStrategy.from_str("123") == OffsetResetStrategy.NONE

    assert OffsetResetStrategy.to_str(OffsetResetStrategy.LATEST) == "latest"
    assert OffsetResetStrategy.to_str(OffsetResetStrategy.EARLIEST) == "earliest"
    assert OffsetResetStrategy.to_str(OffsetResetStrategy.NONE) == "none"
    assert OffsetResetStrategy.to_str(100) == "timestamp(100)"


def test_fetch_result_and_error(loop):
    # Add some data
    result = FetchResult(
        TopicPartition("test", 0),
        assignment=mock.Mock(),
        partition_records=mock.Mock(next_fetch_offset=0),
        backoff=0,
    )

    assert repr(result) == "<FetchResult position=0>"
    error = FetchError(error=OffsetOutOfRangeError({}), backoff=0)

    assert repr(error) == "<FetchError error=OffsetOutOfRangeError({})>"


@pytest.mark.usefixtures("setup_test_class_serverless")
class TestFetcher(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self._cleanup = []

    def tearDown(self):
        super().tearDown()
        for coro, args, kw in reversed(self._cleanup):
            task = asyncio.wait_for(coro(*args, **kw), 30)
            self.loop.run_until_complete(task)

    def add_cleanup(self, cb_or_coro, *args, **kw):
        self._cleanup.append((cb_or_coro, args, kw))

    @run_until_complete
    async def test_fetcher__update_fetch_positions(self):
        client = AIOKafkaClient(bootstrap_servers=[])
        subscriptions = SubscriptionState()
        fetcher = Fetcher(client, subscriptions)
        self.add_cleanup(fetcher.close)
        # Disable background task
        fetcher._fetch_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await fetcher._fetch_task
        fetcher._fetch_task = asyncio.create_task(asyncio.sleep(1000000))

        partition = TopicPartition("test", 0)
        offsets = {partition: OffsetAndTimestamp(12, -1)}

        async def _proc_offset_request(node_id, topic_data):
            return offsets

        fetcher._proc_offset_request = mock.Mock()
        fetcher._proc_offset_request.side_effect = _proc_offset_request

        def reset_assignment():
            subscriptions.assign_from_user({partition})
            assignment = subscriptions.subscription.assignment
            tp_state = assignment.state_value(partition)
            return assignment, tp_state

        assignment, tp_state = reset_assignment()

        self.assertIsNone(tp_state._position)

        # CASE: reset from committed
        # In basic case we will need to wait for committed
        update_task = asyncio.create_task(
            fetcher._update_fetch_positions(assignment, 0, [partition]),
        )
        await asyncio.sleep(0.1)
        self.assertFalse(update_task.done())
        # Will continue only after committed is resolved
        tp_state.update_committed(OffsetAndMetadata(4, ""))
        needs_wakeup = await update_task
        self.assertFalse(needs_wakeup)
        self.assertEqual(tp_state._position, 4)
        self.assertEqual(fetcher._proc_offset_request.call_count, 0)

        # CASE: will not query committed if position already present
        await fetcher._update_fetch_positions(assignment, 0, [partition])
        self.assertEqual(tp_state._position, 4)
        self.assertEqual(fetcher._proc_offset_request.call_count, 0)

        # CASE: awaiting_reset for the partition
        tp_state.await_reset(OffsetResetStrategy.LATEST)
        self.assertIsNone(tp_state._position)
        await fetcher._update_fetch_positions(assignment, 0, [partition])
        self.assertEqual(tp_state._position, 12)
        self.assertEqual(fetcher._proc_offset_request.call_count, 1)

        # CASE: seeked while waiting for committed to be resolved
        assignment, tp_state = reset_assignment()
        update_task = asyncio.create_task(
            fetcher._update_fetch_positions(assignment, 0, [partition]),
        )
        await asyncio.sleep(0.1)
        self.assertFalse(update_task.done())

        tp_state.seek(8)
        tp_state.update_committed(OffsetAndMetadata(4, ""))
        await update_task
        self.assertEqual(tp_state._position, 8)
        self.assertEqual(fetcher._proc_offset_request.call_count, 1)

        # CASE: awaiting_reset during waiting for committed
        assignment, tp_state = reset_assignment()
        update_task = asyncio.create_task(
            fetcher._update_fetch_positions(assignment, 0, [partition]),
        )
        await asyncio.sleep(0.1)
        self.assertFalse(update_task.done())

        tp_state.await_reset(OffsetResetStrategy.LATEST)
        tp_state.update_committed(OffsetAndMetadata(4, ""))
        await update_task
        self.assertEqual(tp_state._position, 12)
        self.assertEqual(fetcher._proc_offset_request.call_count, 2)

        # CASE: reset using default strategy if committed offset undefined
        assignment, tp_state = reset_assignment()
        loop = asyncio.get_running_loop()
        loop.call_later(0.01, tp_state.update_committed, OffsetAndMetadata(-1, ""))
        await fetcher._update_fetch_positions(assignment, 0, [partition])
        self.assertEqual(tp_state._position, 12)
        self.assertEqual(fetcher._records, {})

        # CASE: set error if _default_reset_strategy = OffsetResetStrategy.NONE
        assignment, tp_state = reset_assignment()
        loop.call_later(0.01, tp_state.update_committed, OffsetAndMetadata(-1, ""))
        fetcher._default_reset_strategy = OffsetResetStrategy.NONE
        needs_wakeup = await fetcher._update_fetch_positions(assignment, 0, [partition])
        self.assertTrue(needs_wakeup)
        self.assertIsNone(tp_state._position)
        self.assertIsInstance(fetcher._records[partition], FetchError)
        fetcher._records.clear()

        # CASE: if _proc_offset_request errored, we will retry on another spin
        fetcher._proc_offset_request.side_effect = UnknownError()
        assignment, tp_state = reset_assignment()
        tp_state.await_reset(OffsetResetStrategy.LATEST)
        await fetcher._update_fetch_positions(assignment, 0, [partition])
        self.assertIsNone(tp_state._position)
        self.assertTrue(tp_state.awaiting_reset)

        # CASE: reset 2 partitions separately, 1 will raise, 1 will get
        #       committed
        fetcher._proc_offset_request.side_effect = _proc_offset_request
        partition2 = TopicPartition("test", 1)
        subscriptions.assign_from_user({partition, partition2})
        assignment = subscriptions.subscription.assignment
        tp_state = assignment.state_value(partition)
        tp_state2 = assignment.state_value(partition2)
        tp_state.await_reset(OffsetResetStrategy.LATEST)
        loop.call_later(0.01, tp_state2.update_committed, OffsetAndMetadata(5, ""))
        await fetcher._update_fetch_positions(assignment, 0, [partition, partition2])
        self.assertEqual(tp_state.position, 12)
        self.assertEqual(tp_state2.position, 5)

    @run_until_complete
    async def test_proc_fetch_request(self):
        client = AIOKafkaClient(bootstrap_servers=[])
        subscriptions = SubscriptionState()
        fetcher = Fetcher(client, subscriptions, auto_offset_reset="latest")

        tp = TopicPartition("test", 0)
        tp_info = (tp.topic, [(tp.partition, 4, 100000)])
        req = FetchRequest(
            -1,  # replica_id
            100,
            100,
            [tp_info],
        )

        async def ready(conn):
            return True

        def force_metadata_update():
            fut = asyncio.get_running_loop().create_future()
            fut.set_result(False)
            return fut

        client.ready = mock.MagicMock()
        client.ready.side_effect = ready
        client.force_metadata_update = mock.MagicMock()
        client.force_metadata_update.side_effect = force_metadata_update
        client.send = mock.MagicMock()

        builder = DefaultRecordBatchBuilder(
            magic=2,
            compression_type=0,
            batch_size=99999999,
            is_transactional=0,
            producer_id=-1,
            producer_epoch=-1,
            base_sequence=0,
        )
        builder.append(
            offset=4, value=b"test msg", key=None, timestamp=None, headers=[]
        )
        raw_batch = bytes(builder.build())

        fetch_response = FetchResponse([("test", [(0, 0, 9, raw_batch)])])

        async def send(node, request):
            nonlocal fetch_response
            return fetch_response

        client.send.side_effect = send
        subscriptions.assign_from_user({tp})
        assignment = subscriptions.subscription.assignment
        tp_state = assignment.state_value(tp)

        # The partition has no active position, so will ignore result
        needs_wake_up = await fetcher._proc_fetch_request(assignment, 0, req)
        self.assertEqual(needs_wake_up, False)
        self.assertEqual(fetcher._records, {})

        # The partition's position does not match request's fetch offset
        subscriptions.seek(tp, 0)
        needs_wake_up = await fetcher._proc_fetch_request(assignment, 0, req)
        self.assertEqual(needs_wake_up, False)
        self.assertEqual(fetcher._records, {})

        subscriptions.seek(tp, 4)
        needs_wake_up = await fetcher._proc_fetch_request(assignment, 0, req)
        self.assertEqual(needs_wake_up, True)
        buf = fetcher._records[tp]
        self.assertEqual(buf.getone().value, b"test msg")

        # If position changed after fetch request passed
        subscriptions.seek(tp, 4)
        needs_wake_up = await fetcher._proc_fetch_request(assignment, 0, req)
        subscriptions.seek(tp, 10)
        self.assertIsNone(buf.getone())

        # If assignment is lost after fetch request passed
        subscriptions.seek(tp, 4)
        needs_wake_up = await fetcher._proc_fetch_request(assignment, 0, req)
        subscriptions.unsubscribe()
        self.assertIsNone(buf.getone())

        subscriptions.assign_from_user({tp})
        assignment = subscriptions.subscription.assignment
        tp_state = assignment.state_value(tp)

        # error -> no partition found (UnknownTopicOrPartitionError)
        subscriptions.seek(tp, 4)
        fetcher._records.clear()
        fetch_response = FetchResponse([("test", [(0, 3, 9, raw_batch)])])
        cc = client.force_metadata_update.call_count
        needs_wake_up = await fetcher._proc_fetch_request(assignment, 0, req)
        self.assertEqual(needs_wake_up, False)
        self.assertEqual(client.force_metadata_update.call_count, cc + 1)

        # error -> topic auth failed (TopicAuthorizationFailedError)
        fetch_response = FetchResponse([("test", [(0, 29, 9, raw_batch)])])
        needs_wake_up = await fetcher._proc_fetch_request(assignment, 0, req)
        self.assertEqual(needs_wake_up, True)
        with self.assertRaises(TopicAuthorizationFailedError):
            await fetcher.next_record([])

        # error -> unknown
        fetch_response = FetchResponse([("test", [(0, -1, 9, raw_batch)])])
        needs_wake_up = await fetcher._proc_fetch_request(assignment, 0, req)
        self.assertEqual(needs_wake_up, False)

        # error -> offset out of range with offset strategy
        fetch_response = FetchResponse([("test", [(0, 1, 9, raw_batch)])])
        needs_wake_up = await fetcher._proc_fetch_request(assignment, 0, req)
        self.assertEqual(needs_wake_up, False)
        self.assertEqual(tp_state.has_valid_position, False)
        self.assertEqual(tp_state.awaiting_reset, True)
        self.assertEqual(tp_state.reset_strategy, OffsetResetStrategy.LATEST)

        # error -> offset out of range without offset strategy
        subscriptions.seek(tp, 4)
        fetcher._default_reset_strategy = OffsetResetStrategy.NONE
        needs_wake_up = await fetcher._proc_fetch_request(assignment, 0, req)
        self.assertEqual(needs_wake_up, True)
        with self.assertRaises(OffsetOutOfRangeError):
            await fetcher.next_record([])

        await fetcher.close()

    def _setup_error_after_data(self):
        subscriptions = SubscriptionState()
        client = AIOKafkaClient(bootstrap_servers=[])
        fetcher = Fetcher(client, subscriptions)
        tp1 = TopicPartition("some_topic", 0)
        tp2 = TopicPartition("some_topic", 1)

        subscriptions.subscribe({"some_topic"})
        subscriptions.assign_from_subscribed({tp1, tp2})
        assignment = subscriptions.subscription.assignment
        subscriptions.seek(tp1, 0)
        subscriptions.seek(tp2, 0)

        # Add some data
        messages = [
            ConsumerRecord(
                topic="some_topic",
                partition=1,
                offset=0,
                timestamp=0,
                timestamp_type=0,
                key=None,
                value=b"some",
                checksum=None,
                serialized_key_size=0,
                serialized_value_size=4,
                headers=[],
            )
        ]
        partition_records = PartitionRecords(
            tp2, mock.Mock(), [], 0, None, None, False, READ_UNCOMMITTED
        )
        partition_records._records_iterator = iter(messages)
        fetcher._records[tp2] = FetchResult(
            tp2, assignment=assignment, partition_records=partition_records, backoff=0
        )
        # Add some error
        fetcher._records[tp1] = FetchError(error=OffsetOutOfRangeError({}), backoff=0)
        return fetcher, tp1, tp2, messages

    @run_until_complete
    async def test_fetched_records_error_after_data(self):
        # Test error after some data. fetched_records should not discard data.
        fetcher, _tp1, tp2, messages = self._setup_error_after_data()

        msg = await fetcher.fetched_records([])
        self.assertEqual(msg, {tp2: messages})

        with self.assertRaises(OffsetOutOfRangeError):
            msg = await fetcher.fetched_records([])

        msg = await fetcher.fetched_records([])
        self.assertEqual(msg, {})

    @run_until_complete
    async def test_next_record_error_after_data(self):
        # Test error after some data. next_record should not discard data.
        fetcher, _tp1, _tp2, messages = self._setup_error_after_data()

        msg = await fetcher.next_record([])
        self.assertEqual(msg, messages[0])

        with self.assertRaises(OffsetOutOfRangeError):
            msg = await fetcher.next_record([])

        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(fetcher.next_record([]), timeout=0.1)

    @run_until_complete
    async def test_compacted_topic_consumption(self):
        # Compacted topics can have offsets skipped
        client = AIOKafkaClient(bootstrap_servers=[])

        async def ready(conn):
            return True

        def force_metadata_update():
            fut = asyncio.get_running_loop().create_future()
            fut.set_result(True)
            return fut

        client.ready = mock.MagicMock()
        client.ready.side_effect = ready
        client.force_metadata_update = mock.MagicMock()
        client.force_metadata_update.side_effect = force_metadata_update
        client.send = mock.MagicMock()

        subscriptions = SubscriptionState()
        fetcher = Fetcher(client, subscriptions)

        tp = TopicPartition("test", 0)
        req = FetchRequest(
            -1,  # replica_id
            100,
            100,
            [(tp.topic, [(tp.partition, 155, 100000)])],
        )

        builder = DefaultRecordBatchBuilder(
            magic=2,
            compression_type=0,
            batch_size=99999999,
            is_transactional=0,
            producer_id=-1,
            producer_epoch=-1,
            base_sequence=0,
        )
        builder.append(160, value=b"12345", key=b"1", timestamp=None, headers=[])
        builder.append(162, value=b"23456", key=b"2", timestamp=None, headers=[])
        builder.append(167, value=b"34567", key=b"3", timestamp=None, headers=[])
        batch = bytes(builder.build())

        resp = FetchResponse(
            [
                (
                    "test",
                    [
                        # partition, error_code, highwater_offset, batch raw bytes
                        (0, 0, 3000, batch)
                    ],
                )
            ]
        )

        async def send(node, ready):
            return resp

        subscriptions.assign_from_user({tp})
        assignment = subscriptions.subscription.assignment
        tp_state = assignment.state_value(tp)
        client.send.side_effect = send

        tp_state.seek(155)
        fetcher._in_flight.add(0)
        needs_wake_up = await fetcher._proc_fetch_request(assignment, 0, req)
        self.assertEqual(needs_wake_up, True)
        buf = fetcher._records[tp]
        # Test successful getone, the closest in batch offset=160
        first = buf.getone()
        self.assertEqual(tp_state.position, 161)
        self.assertEqual((first.value, first.key, first.offset), (b"12345", b"1", 160))

        # Test successful getmany
        second, third = buf.getall()
        self.assertEqual(tp_state.position, 168)
        self.assertEqual(
            (second.value, second.key, second.offset), (b"23456", b"2", 162)
        )
        self.assertEqual((third.value, third.key, third.offset), (b"34567", b"3", 167))

    @run_until_complete
    async def test_fetcher_offsets_for_times(self):
        client = AIOKafkaClient(bootstrap_servers=[])

        async def ready(conn):
            return True

        async def _maybe_wait_metadata():
            return False

        client.ready = mock.MagicMock()
        client.ready.side_effect = ready
        client._maybe_wait_metadata = mock.MagicMock()
        client._maybe_wait_metadata.side_effect = _maybe_wait_metadata
        client.cluster.leader_for_partition = mock.MagicMock()
        client.cluster.leader_for_partition.return_value = 0

        subscriptions = SubscriptionState()
        fetcher = Fetcher(client, subscriptions)
        tp0 = TopicPartition("topic", 0)
        tp1 = TopicPartition("topic", 1)

        # Timeouting will result in KafkaTimeoutError
        with mock.patch.object(fetcher, "_proc_offset_requests") as mocked:
            mocked.side_effect = TimeoutError

            with self.assertRaises(KafkaTimeoutError):
                await fetcher.get_offsets_by_times({tp0: 0}, 1000)

        # Broker returns UnsupportedForMessageFormatError
        with mock.patch.object(client, "send") as mocked:

            async def mock_send(node_id, request):
                return OffsetResponse_v1(
                    [("topic", [(0, 43, -1, -1)]), ("topic", [(1, 0, 1000, 9999)])]
                )

            mocked.side_effect = mock_send
            offsets = await fetcher.get_offsets_by_times({tp0: 0, tp1: 0}, 1000)
            self.assertEqual(
                offsets,
                {
                    tp0: None,
                    tp1: OffsetAndTimestamp(9999, 1000),
                },
            )
        # Brokers returns NotLeaderForPartitionError
        with mock.patch.object(client, "send") as mocked:

            async def mock_send(node_id, request):
                return OffsetResponse_v1(
                    [
                        ("topic", [(0, 6, -1, -1)]),
                    ]
                )

            mocked.side_effect = mock_send
            with self.assertRaises(NotLeaderForPartitionError):
                await fetcher._proc_offset_request(0, {"topic": (0, 1000)})

        # Broker returns UnknownTopicOrPartitionError
        with mock.patch.object(client, "send") as mocked:

            async def mock_send(node_id, request):
                return OffsetResponse_v1(
                    [
                        ("topic", [(0, 3, -1, -1)]),
                    ]
                )

            mocked.side_effect = mock_send
            with (
                self.assertLogs("aiokafka.consumer.fetcher", "WARN") as cm,
                self.assertRaises(UnknownTopicOrPartitionError),
            ):
                await fetcher._proc_offset_request(0, {"topic": (0, 1000)})
            if cm is not None:
                self.assertIn("Received unknown topic or partition error", cm.output[0])

    @run_until_complete
    async def test_solitary_abort_marker(self):
        # An abort marker may not be preceded by any aborted messages

        # Setup: Create a record batch (control batch) containing
        # a single transaction abort marker.
        builder = DefaultRecordBatchBuilder(
            magic=2,
            compression_type=0,
            is_transactional=True,
            producer_id=3,
            producer_epoch=1,
            base_sequence=-1,
            batch_size=999,
        )
        orig_get_attributes = builder._get_attributes
        builder._get_attributes = lambda *args, **kwargs: (
            # Make batch a control batch
            orig_get_attributes(*args, **kwargs)
            | DefaultRecordBatchBuilder.CONTROL_MASK
        )
        builder.append(
            offset=0,
            timestamp=1631276519572,
            # transaction abort marker
            key=b"\x00\x00\x00\x00",
            value=b"\x00\x00\x00\x00\x00\x00",
            headers=[],
        )
        buffer = builder.build()
        records = MemoryRecords(bytes(buffer))

        # Test: In aiokafka>=0.7.2, the following line would result in a an
        # exception, because the implementation assumed that any transaction
        # abort marker would be preceded by at least one aborted message
        # originating from the same producer_id. However, this appears to
        # not always be the case, as reported in
        # https://github.com/aio-libs/aiokafka/issues/781 .
        partition_recs = PartitionRecords(
            tp=TopicPartition("test-topic", 0),
            records=records,
            aborted_transactions=[],
            fetch_offset=0,
            key_deserializer=None,
            value_deserializer=None,
            check_crcs=True,
            isolation_level=READ_COMMITTED,
        )

        # Since isolation_level is READ_COMMITTED, no consumer records are
        # expected to be returned here.
        self.assertEqual(len(list(partition_recs)), 0)

    async def _make_backoff_test_fetcher(
        self, retry_backoff_ms=100, fetcher_timeout=0.5, pause_routine=True
    ):
        client = AIOKafkaClient(bootstrap_servers=[])
        client.force_metadata_update = mock.MagicMock()

        def force_metadata_update():
            fut = asyncio.get_running_loop().create_future()
            fut.set_result(False)
            return fut

        client.force_metadata_update.side_effect = force_metadata_update
        client.cluster.leader_for_partition = mock.MagicMock(return_value=0)
        subscriptions = SubscriptionState()
        fetcher = Fetcher(
            client,
            subscriptions,
            retry_backoff_ms=retry_backoff_ms,
            fetcher_timeout=fetcher_timeout,
        )
        self.add_cleanup(fetcher.close)
        if pause_routine:
            fetcher._fetch_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await fetcher._fetch_task
            fetcher._fetch_task = asyncio.create_task(asyncio.sleep(1000000))
        return client, subscriptions, fetcher

    @run_until_complete
    async def test_proc_fetch_request_notleader_and_unknown_partition_backoff(self):
        for error_cls in (NotLeaderForPartitionError, UnknownTopicOrPartitionError):
            with self.subTest(error=error_cls.__name__):
                client, subscriptions, fetcher = await self._make_backoff_test_fetcher(
                    retry_backoff_ms=200, fetcher_timeout=1.0
                )

                tp0 = TopicPartition("test", 0)
                tp1 = TopicPartition("test", 1)
                req = FetchRequest(
                    -1,
                    100,
                    100,
                    [("test", [(0, 4, 100000), (1, 4, 100000)])],
                )

                builder = DefaultRecordBatchBuilder(
                    magic=2,
                    compression_type=0,
                    batch_size=99999999,
                    is_transactional=0,
                    producer_id=-1,
                    producer_epoch=-1,
                    base_sequence=0,
                )
                builder.append(
                    offset=4, value=b"ok", key=None, timestamp=None, headers=[]
                )
                raw_batch = bytes(builder.build())
                response = FetchResponse(
                    [
                        (
                            "test",
                            [
                                (0, error_cls.errno, 9, b""),
                                (1, 0, 9, raw_batch),
                            ],
                        )
                    ]
                )

                async def send(node, request, resp=response):
                    return resp

                client.send = mock.MagicMock(side_effect=send)
                subscriptions.assign_from_user({tp0, tp1})
                assignment = subscriptions.subscription.assignment
                subscriptions.seek(tp0, 4)
                subscriptions.seek(tp1, 4)

                needs_wakeup = await fetcher._proc_fetch_request(assignment, 0, req)
                self.assertTrue(needs_wakeup)
                self.assertEqual(client.force_metadata_update.call_count, 1)

                # Clear tp1 buffered records so both partitions would be fetchable
                # without per-partition backoff.
                fetcher._records.clear()
                fetch_requests, _, timeout, _, _ = fetcher._get_actions_per_node(
                    assignment
                )
                self.assertEqual(len(fetch_requests), 1)
                _node_id, next_req = fetch_requests[0]
                requested_partitions = [
                    (topic, p_info[0])
                    for topic, parts in next_req.topics
                    for p_info in parts
                ]
                self.assertEqual(requested_partitions, [("test", 1)])
                self.assertGreater(timeout, 0)
                self.assertLessEqual(timeout, 0.2)

                # After the backoff expires, tp0 is fetched again.
                deadline = asyncio.get_running_loop().time() + 1.0
                while True:
                    fetch_requests, _, timeout, _, _ = fetcher._get_actions_per_node(
                        assignment
                    )
                    requested_partitions = sorted(
                        (topic, p_info[0])
                        for _node_id, r in fetch_requests
                        for topic, parts in r.topics
                        for p_info in parts
                    )
                    if requested_partitions == [("test", 0), ("test", 1)]:
                        break
                    if asyncio.get_running_loop().time() > deadline:
                        self.fail("Expected tp0 backoff to expire")
                    await asyncio.sleep(0.02)

                self.assertEqual(timeout, 1.0)

    @run_until_complete
    async def test_get_actions_per_node_all_partitions_backed_off(self):
        client, subscriptions, fetcher = await self._make_backoff_test_fetcher(
            retry_backoff_ms=200, fetcher_timeout=1.0
        )

        tp0 = TopicPartition("test", 0)
        req = FetchRequest(-1, 100, 100, [("test", [(0, 0, 100000)])])

        async def send(node, request):
            return FetchResponse(
                [("test", [(0, NotLeaderForPartitionError.errno, 0, b"")])]
            )

        client.send = mock.MagicMock(side_effect=send)
        subscriptions.assign_from_user({tp0})
        assignment = subscriptions.subscription.assignment
        subscriptions.seek(tp0, 0)

        await fetcher._proc_fetch_request(assignment, 0, req)
        fetch_requests, _, timeout, _, _ = fetcher._get_actions_per_node(assignment)
        self.assertEqual(fetch_requests, [])
        self.assertGreater(timeout, 0)
        self.assertLessEqual(timeout, 0.2)

    @run_until_complete
    async def test_get_actions_per_node_zero_retry_backoff(self):
        client, subscriptions, fetcher = await self._make_backoff_test_fetcher(
            retry_backoff_ms=0, fetcher_timeout=1.0
        )

        tp0 = TopicPartition("test", 0)
        req = FetchRequest(-1, 100, 100, [("test", [(0, 0, 100000)])])

        async def send(node, request):
            return FetchResponse(
                [("test", [(0, NotLeaderForPartitionError.errno, 0, b"")])]
            )

        client.send = mock.MagicMock(side_effect=send)
        subscriptions.assign_from_user({tp0})
        assignment = subscriptions.subscription.assignment
        subscriptions.seek(tp0, 0)

        await fetcher._proc_fetch_request(assignment, 0, req)
        fetch_requests, _, timeout, _, _ = fetcher._get_actions_per_node(assignment)
        self.assertEqual(len(fetch_requests), 1)
        self.assertEqual(timeout, 1.0)

    @run_until_complete
    async def test_get_actions_per_node_min_of_prefetch_and_fetch_backoff(self):
        client, subscriptions, fetcher = await self._make_backoff_test_fetcher(
            retry_backoff_ms=1000, fetcher_timeout=2.0
        )

        tp0 = TopicPartition("test", 0)
        tp1 = TopicPartition("test", 1)
        subscriptions.assign_from_user({tp0, tp1})
        assignment = subscriptions.subscription.assignment
        subscriptions.seek(tp0, 0)
        subscriptions.seek(tp1, 0)

        req = FetchRequest(-1, 100, 100, [("test", [(0, 0, 100000)])])

        async def send(node, request):
            return FetchResponse(
                [("test", [(0, NotLeaderForPartitionError.errno, 0, b"")])]
            )

        client.send = mock.MagicMock(side_effect=send)

        # Prefetch backoff (0.15s) < fetch backoff (1.0s)
        await fetcher._proc_fetch_request(assignment, 0, req)
        fetcher._records[tp1] = FetchError(
            error=OffsetOutOfRangeError({}), backoff=0.15
        )
        _, _, timeout, _, _ = fetcher._get_actions_per_node(assignment)
        self.assertGreater(timeout, 0)
        self.assertLessEqual(timeout, 0.15)

        # Fetch backoff (0.2s) < prefetch backoff (1.0s)
        fetcher._retry_backoff = 0.2
        await fetcher._proc_fetch_request(assignment, 0, req)
        fetcher._records[tp1] = FetchError(error=OffsetOutOfRangeError({}), backoff=1.0)
        _, _, timeout, _, _ = fetcher._get_actions_per_node(assignment)
        self.assertGreater(timeout, 0)
        self.assertLessEqual(timeout, 0.2)

    @run_until_complete
    async def test_fetch_requests_routine_backs_off_while_metadata_pending(self):
        client, subscriptions, _fetcher = await self._make_backoff_test_fetcher(
            retry_backoff_ms=150, fetcher_timeout=1.0, pause_routine=False
        )
        pending_metadata = asyncio.get_running_loop().create_future()
        client.force_metadata_update = mock.MagicMock(return_value=pending_metadata)

        tp0 = TopicPartition("test", 0)

        async def send(node, request):
            return FetchResponse(
                [("test", [(0, NotLeaderForPartitionError.errno, 0, b"")])]
            )

        client.send = mock.MagicMock(side_effect=send)
        subscriptions.assign_from_user({tp0})
        subscriptions.seek(tp0, 0)

        await asyncio.sleep(0.22)
        # With 150ms backoff, over 220ms the routine should issue at most 2 fetches
        # instead of spinning in a tight loop.
        self.assertGreaterEqual(client.send.call_count, 1)
        self.assertLessEqual(client.send.call_count, 2)

    @run_until_complete
    async def test_fetch_backoff_does_not_delay_new_leader_or_kip392_fallback(self):
        client, subscriptions, fetcher = await self._make_backoff_test_fetcher(
            retry_backoff_ms=5000, fetcher_timeout=1.0
        )
        tp0 = TopicPartition("test", 0)
        req = FetchRequest(-1, 100, 100, [("test", [(0, 0, 100000)])])

        async def send(node, request):
            return FetchResponse(
                [("test", [(0, NotLeaderForPartitionError.errno, 0, b"")])]
            )

        client.send = mock.MagicMock(side_effect=send)
        client.cluster.broker_metadata = mock.MagicMock(return_value=mock.Mock())
        subscriptions.assign_from_user({tp0})
        assignment = subscriptions.subscription.assignment
        subscriptions.seek(tp0, 0)

        # Follower (node 7) rejects with NotLeader while cluster knows leader is 1.
        fetcher._update_preferred_read_replica(tp0, 7)
        client.cluster.leader_for_partition.return_value = 1
        await fetcher._proc_fetch_request(assignment, 7, req)

        fetch_requests, _, timeout, _, _ = fetcher._get_actions_per_node(assignment)
        self.assertEqual(len(fetch_requests), 1)
        self.assertEqual(fetch_requests[0][0], 1)
        self.assertEqual(timeout, 1.0)

        # If leader 1 immediately hints follower 7 again, keep backing off 7.
        fetcher._update_preferred_read_replica(tp0, 7)
        fetch_requests, _, timeout, _, _ = fetcher._get_actions_per_node(assignment)
        self.assertEqual(fetch_requests, [])
        self.assertGreater(timeout, 0)
        self.assertLessEqual(timeout, 5.0)

        # Same node (1) rejecting backs off until metadata moves tp0 to node 2.
        fetcher._preferred_read_replica.pop(tp0, None)
        await fetcher._proc_fetch_request(assignment, 1, req)
        fetch_requests, _, timeout, _, _ = fetcher._get_actions_per_node(assignment)
        self.assertEqual(fetch_requests, [])
        self.assertGreater(timeout, 0)
        self.assertLessEqual(timeout, 5.0)

        client.cluster.leader_for_partition.return_value = 2
        fetch_requests, _, timeout, _, _ = fetcher._get_actions_per_node(assignment)
        self.assertEqual(len(fetch_requests), 1)
        self.assertEqual(fetch_requests[0][0], 2)
        self.assertEqual(timeout, 1.0)

        # Flipping metadata back to node 1 still respects node 1's active backoff.
        client.cluster.leader_for_partition.return_value = 1
        fetch_requests, _, timeout, _, _ = fetcher._get_actions_per_node(assignment)
        self.assertEqual(fetch_requests, [])
        self.assertGreater(timeout, 0)
        self.assertLessEqual(timeout, 5.0)

    @run_until_complete
    async def test_fetch_backoff_tracks_multiple_rejecting_brokers(self):
        client, subscriptions, fetcher = await self._make_backoff_test_fetcher(
            retry_backoff_ms=5000, fetcher_timeout=1.0
        )
        tp0 = TopicPartition("test", 0)
        req = FetchRequest(-1, 100, 100, [("test", [(0, 0, 100000)])])

        async def send(node, request):
            return FetchResponse(
                [("test", [(0, NotLeaderForPartitionError.errno, 0, b"")])]
            )

        client.send = mock.MagicMock(side_effect=send)
        subscriptions.assign_from_user({tp0})
        assignment = subscriptions.subscription.assignment
        subscriptions.seek(tp0, 0)

        # Broker 1 rejects tp0.
        client.cluster.leader_for_partition.return_value = 1
        await fetcher._proc_fetch_request(assignment, 1, req)
        fetch_requests, _, timeout, _, _ = fetcher._get_actions_per_node(assignment)
        self.assertEqual(fetch_requests, [])
        self.assertGreater(timeout, 0)
        self.assertLessEqual(timeout, 5.0)

        # Metadata moves tp0 to broker 2, which also rejects it.
        client.cluster.leader_for_partition.return_value = 2
        fetch_requests, _, timeout, _, _ = fetcher._get_actions_per_node(assignment)
        self.assertEqual(len(fetch_requests), 1)
        self.assertEqual(fetch_requests[0][0], 2)
        await fetcher._proc_fetch_request(assignment, 2, req)
        fetch_requests, _, timeout, _, _ = fetcher._get_actions_per_node(assignment)
        self.assertEqual(fetch_requests, [])
        self.assertGreater(timeout, 0)
        self.assertLessEqual(timeout, 5.0)

        # Switching back to broker 1 must still honor broker 1's active backoff.
        client.cluster.leader_for_partition.return_value = 1
        fetch_requests, _, timeout, _, _ = fetcher._get_actions_per_node(assignment)
        self.assertEqual(fetch_requests, [])
        self.assertGreater(timeout, 0)
        self.assertLessEqual(timeout, 5.0)

    @run_until_complete
    async def test_fetch_requests_routine_wakes_on_metadata_update_for_new_leader(self):
        tp0 = TopicPartition("test", 0)

        # Part 1: metadata resolves with same leader -> no extra fetch during backoff.
        client1, subscriptions1, fetcher1 = await self._make_backoff_test_fetcher(
            retry_backoff_ms=5000, fetcher_timeout=5.0, pause_routine=False
        )
        md_fut_same = asyncio.get_running_loop().create_future()
        client1.force_metadata_update = mock.MagicMock(return_value=md_fut_same)
        fetcher1._get_actions_per_node = mock.MagicMock(
            wraps=fetcher1._get_actions_per_node
        )

        async def send_not_leader(node, request):
            return FetchResponse(
                [("test", [(0, NotLeaderForPartitionError.errno, 0, b"")])]
            )

        client1.send = mock.MagicMock(side_effect=send_not_leader)
        subscriptions1.assign_from_user({tp0})
        subscriptions1.seek(tp0, 0)

        deadline = asyncio.get_running_loop().time() + 1.0
        while client1.force_metadata_update.call_count < 1:
            if asyncio.get_running_loop().time() > deadline:
                self.fail("Expected initial fetch request and metadata refresh")
            await asyncio.sleep(0.01)

        # Let the routine enter asyncio.wait before resolving metadata.
        await asyncio.sleep(0.05)
        fetcher1._get_actions_per_node.reset_mock()
        md_fut_same.set_result(True)
        await asyncio.sleep(0.05)
        self.assertEqual(client1.send.call_count, 1)
        self.assertLessEqual(fetcher1._get_actions_per_node.call_count, 3)

        # Part 2: metadata resolves with a new leader -> wakes and fetches immediately.
        client2, subscriptions2, _fetcher2 = await self._make_backoff_test_fetcher(
            retry_backoff_ms=5000, fetcher_timeout=5.0, pause_routine=False
        )
        md_fut_new = asyncio.get_running_loop().create_future()
        client2.force_metadata_update = mock.MagicMock(return_value=md_fut_new)
        sent_nodes = []

        async def send_track_nodes(node, request):
            sent_nodes.append(node)
            return FetchResponse(
                [("test", [(0, NotLeaderForPartitionError.errno, 0, b"")])]
            )

        client2.send = mock.MagicMock(side_effect=send_track_nodes)
        subscriptions2.assign_from_user({tp0})
        subscriptions2.seek(tp0, 0)

        deadline = asyncio.get_running_loop().time() + 1.0
        while client2.force_metadata_update.call_count < 1:
            if asyncio.get_running_loop().time() > deadline:
                self.fail("Expected initial fetch on node 0 and metadata refresh")
            await asyncio.sleep(0.01)

        # Let the routine park in asyncio.wait on the 5s backoff before updating.
        await asyncio.sleep(0.05)
        self.assertEqual(sent_nodes, [0])
        client2.cluster.leader_for_partition.return_value = 1
        md_fut_new.set_result(True)

        deadline = asyncio.get_running_loop().time() + 0.5
        while len(sent_nodes) < 2:
            if asyncio.get_running_loop().time() > deadline:
                self.fail("Expected fetch on new leader 1 after metadata update")
            await asyncio.sleep(0.01)

        self.assertEqual(sent_nodes, [0, 1])

    @run_until_complete
    async def test_fetch_requests_routine_clears_fetch_backoff_on_unassign(self):
        client, subscriptions, _fetcher = await self._make_backoff_test_fetcher(
            retry_backoff_ms=5000, fetcher_timeout=1.0, pause_routine=False
        )
        pending_metadata = asyncio.get_running_loop().create_future()
        client.force_metadata_update = mock.MagicMock(return_value=pending_metadata)
        tp0 = TopicPartition("test", 0)

        async def send(node, request):
            return FetchResponse(
                [("test", [(0, NotLeaderForPartitionError.errno, 0, b"")])]
            )

        client.send = mock.MagicMock(side_effect=send)
        subscriptions.assign_from_user({tp0})
        subscriptions.seek(tp0, 0)

        deadline = asyncio.get_running_loop().time() + 1.0
        while client.send.call_count < 1:
            if asyncio.get_running_loop().time() > deadline:
                self.fail("Expected initial fetch request")
            await asyncio.sleep(0.01)

        # Confirm the routine is backed off before unassigning.
        await asyncio.sleep(0.05)
        self.assertEqual(client.send.call_count, 1)

        # Reassigning the same partition clears stale backoff and fetches immediately.
        subscriptions.unsubscribe()
        subscriptions.assign_from_user({tp0})
        subscriptions.seek(tp0, 0)

        deadline = asyncio.get_running_loop().time() + 1.0
        while client.send.call_count < 2:
            if asyncio.get_running_loop().time() > deadline:
                self.fail("Expected fetch to resume immediately after reassignment")
            await asyncio.sleep(0.01)
