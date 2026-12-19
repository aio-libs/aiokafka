import asyncio
import unittest
from unittest import mock

import pytest

from aiokafka.cluster import ClusterMetadata
from aiokafka.errors import (
    KafkaTimeoutError,
    LeaderNotAvailableError,
    NotLeaderForPartitionError,
)
from aiokafka.producer.message_accumulator import (
    BatchBuilder,
    MessageAccumulator,
    MessageBatch,
)
from aiokafka.structs import TopicPartition

from ._testutil import run_until_complete


@pytest.mark.usefixtures("setup_test_class_serverless")
class TestMessageAccumulator(unittest.TestCase):
    @run_until_complete
    async def test_basic(self):
        cluster = ClusterMetadata(metadata_max_age_ms=10000)
        ma = MessageAccumulator(cluster, 1000, 0, 30)
        data_waiter = ma.waiter()
        done, _ = await asyncio.wait([data_waiter], timeout=0.2)
        self.assertFalse(bool(done))  # no data in accumulator yet...

        tp0 = TopicPartition("test-topic", 0)
        tp1 = TopicPartition("test-topic", 1)
        await ma.add_message(tp0, b"key", b"value", timeout=2)
        await ma.add_message(tp1, None, b"value without key", timeout=2)

        done, _ = await asyncio.wait([data_waiter], timeout=0.2)
        self.assertTrue(bool(done))

        batches, unknown_leaders_exist = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(batches, {})
        self.assertEqual(unknown_leaders_exist, True)

        def mocked_leader_for_partition(tp):
            if tp == tp0:
                return 0
            if tp == tp1:
                return 1
            return -1

        cluster.leader_for_partition = mock.MagicMock()
        cluster.leader_for_partition.side_effect = mocked_leader_for_partition
        batches, unknown_leaders_exist = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(len(batches), 2)
        self.assertEqual(unknown_leaders_exist, False)
        m_set0 = batches[0].get(tp0)
        self.assertEqual(type(m_set0), MessageBatch)
        m_set1 = batches[1].get(tp1)
        self.assertEqual(type(m_set1), MessageBatch)
        self.assertEqual(m_set0.expired(), False)

        data_waiter = asyncio.ensure_future(ma.waiter())
        done, _ = await asyncio.wait([data_waiter], timeout=0.2)
        self.assertFalse(bool(done))  # no data in accumulator again...

        # testing batch overflow
        tp2 = TopicPartition("test-topic", 2)
        await ma.add_message(tp0, None, b"some short message", timeout=2)
        await ma.add_message(tp0, None, b"some other short message", timeout=2)
        await ma.add_message(tp1, None, b"0123456789" * 70, timeout=2)
        await ma.add_message(tp2, None, b"message to unknown leader", timeout=2)
        # next we try to add message with len=500,
        # as we have buffer_size=1000 coroutine will block until data will be
        # drained
        add_task = asyncio.create_task(
            ma.add_message(tp1, None, b"0123456789" * 50, timeout=2)
        )
        done, _ = await asyncio.wait([add_task], timeout=0.2)
        self.assertFalse(bool(done))

        batches, unknown_leaders_exist = ma.drain_by_nodes(ignore_nodes=[1, 2])
        self.assertEqual(unknown_leaders_exist, True)
        m_set0 = batches[0].get(tp0)
        self.assertEqual(m_set0._builder._relative_offset, 2)
        m_set1 = batches[1].get(tp1)
        self.assertEqual(m_set1, None)

        done, _ = await asyncio.wait([add_task], timeout=0.1)
        self.assertFalse(bool(done))  # we still not drained data for tp1

        batches, unknown_leaders_exist = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(unknown_leaders_exist, True)
        m_set0 = batches[0].get(tp0)
        self.assertEqual(m_set0, None)
        m_set1 = batches[1].get(tp1)
        self.assertEqual(m_set1._builder._relative_offset, 1)

        done, _ = await asyncio.wait([add_task], timeout=0.2)
        self.assertTrue(bool(done))
        batches, unknown_leaders_exist = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(unknown_leaders_exist, True)
        m_set1 = batches[1].get(tp1)
        self.assertEqual(m_set1._builder._relative_offset, 1)

    @run_until_complete
    async def test_batch_lingering(self):
        tp0 = TopicPartition("test-topic", 0)
        tp1 = TopicPartition("test-topic", 1)

        def mocked_leader_for_partition(tp):
            return 0

        cluster = ClusterMetadata(metadata_max_age_ms=10000)
        cluster.leader_for_partition = mock.MagicMock()
        cluster.leader_for_partition.side_effect = mocked_leader_for_partition

        ma = MessageAccumulator(
            cluster, compression_type=0, batch_size=90, batch_ttl=10, linger_ms=2000
        )
        await ma.add_message(tp0, None, b"hello", timeout=2)

        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        # it should not be ready yet (linger time)
        self.assertEqual(len(batches), 0)
        waiter = ma.waiter()
        await waiter
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        # it should be ready (linger time reached)
        self.assertEqual(len(batches), 1)
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        # Nothing to do here
        self.assertEqual(len(batches), 0)

        await ma.add_message(tp1, None, b"hello", timeout=2)
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(len(batches), 0)
        await ma.add_message(tp1, None, b"hello", timeout=2)
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(len(batches), 0)
        # this write should block as the buffer is full
        waiter = ma.waiter()
        add_task = asyncio.create_task(ma.add_message(tp1, None, b"hello", timeout=2))
        await waiter
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        # it should be ready (max size reached)
        self.assertEqual(len(batches), 1)
        await add_task

    @run_until_complete
    async def test_batch_done(self):
        tp0 = TopicPartition("test-topic", 0)
        tp1 = TopicPartition("test-topic", 1)
        tp2 = TopicPartition("test-topic", 2)
        tp3 = TopicPartition("test-topic", 3)

        def mocked_leader_for_partition(tp):
            if tp == tp0:
                return 0
            if tp == tp1:
                return 1
            if tp == tp2:
                return -1
            return None

        cluster = ClusterMetadata(metadata_max_age_ms=10000)
        cluster.leader_for_partition = mock.MagicMock()
        cluster.leader_for_partition.side_effect = mocked_leader_for_partition

        ma = MessageAccumulator(cluster, 1000, 0, 1)
        fut1 = await ma.add_message(tp2, None, b"msg for tp@2", timeout=2)
        fut2 = await ma.add_message(tp3, None, b"msg for tp@3", timeout=2)
        await ma.add_message(tp1, None, b"0123456789" * 70, timeout=2)
        with self.assertRaises(KafkaTimeoutError):
            await ma.add_message(tp1, None, b"0123456789" * 70, timeout=2)
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(batches[1][tp1].expired(), True)
        with self.assertRaises(LeaderNotAvailableError):
            await fut1
        with self.assertRaises(NotLeaderForPartitionError):
            await fut2

        fut01 = await ma.add_message(tp0, b"key0", b"value#0", timeout=2)
        fut02 = await ma.add_message(tp0, b"key1", b"value#1", timeout=2)
        fut10 = await ma.add_message(tp1, None, b"0123456789" * 70, timeout=2)
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(batches[0][tp0].expired(), False)
        self.assertEqual(batches[1][tp1].expired(), False)
        batch_data = batches[0][tp0].get_data_buffer()
        self.assertEqual(type(batch_data), bytearray)
        batches[0][tp0].done(base_offset=10)

        class TestException(Exception):
            pass

        batches[1][tp1].failure(exception=TestException())

        res = await fut01
        self.assertEqual(res.topic, "test-topic")
        self.assertEqual(res.partition, 0)
        self.assertEqual(res.offset, 10)
        res = await fut02
        self.assertEqual(res.topic, "test-topic")
        self.assertEqual(res.partition, 0)
        self.assertEqual(res.offset, 11)
        with self.assertRaises(TestException):
            await fut10

        fut01 = await ma.add_message(tp0, b"key0", b"value#0", timeout=2)
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        batches[0][tp0].done_noack()
        res = await fut01
        self.assertEqual(res, None)

        # cancelling future
        fut01 = await ma.add_message(tp0, b"key0", b"value#2", timeout=2)
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        fut01.cancel()
        batches[0][tp0].done(base_offset=21)  # no error in this case

    def test_message_batch_builder_basic(self):
        batch_size = 1000
        msg_count = 3
        key = b"test key"
        value = b"test value"
        builder = BatchBuilder(batch_size, 0, is_transactional=False)
        self.assertEqual(builder._relative_offset, 0)
        self.assertIsNone(builder._buffer)
        self.assertFalse(builder._closed)
        self.assertEqual(builder.size(), 61)
        self.assertEqual(builder.record_count(), 0)

        # adding messages returns size and increments appropriate values
        for num in range(1, msg_count + 1):
            old_size = builder.size()
            metadata = builder.append(key=key, value=value, timestamp=None)
            self.assertIsNotNone(metadata)
            msg_size = metadata.size
            self.assertTrue(msg_size > 0)
            self.assertEqual(builder.size(), old_size + msg_size)
            self.assertEqual(builder.record_count(), num)
        old_size = builder.size()
        old_count = builder.record_count()

        # close the builder
        buf = builder._build()
        self.assertIsNotNone(builder._buffer)
        self.assertEqual(buf, builder._buffer)
        self.assertTrue(builder._closed)

        # nothing can be added after the builder has been closed
        old_size = builder.size()
        metadata = builder.append(key=key, value=value, timestamp=None)
        self.assertIsNone(metadata)
        self.assertEqual(builder.size(), old_size)
        self.assertEqual(builder.record_count(), old_count)

    @run_until_complete
    async def test_add_batch_builder(self):
        tp0 = TopicPartition("test-topic", 0)
        tp1 = TopicPartition("test-topic", 1)

        def mocked_leader_for_partition(tp):
            if tp == tp0:
                return 0
            if tp == tp1:
                return 1
            return None

        cluster = ClusterMetadata(metadata_max_age_ms=10000)
        cluster.leader_for_partition = mock.MagicMock()
        cluster.leader_for_partition.side_effect = mocked_leader_for_partition

        ma = MessageAccumulator(cluster, 1000, 0, 1)
        builder0 = ma.create_builder()
        builder1_1 = ma.create_builder()
        builder1_2 = ma.create_builder()

        # batches may queued one-per-TP
        self.assertFalse(ma._waiter_future.done())
        await ma.add_batch(builder0, tp0, 1)
        self.assertTrue(ma._waiter_future.done())
        self.assertEqual(len(ma._batches[tp0]), 1)

        await ma.add_batch(builder1_1, tp1, 1)
        self.assertEqual(len(ma._batches[tp1]), 1)
        with self.assertRaises(KafkaTimeoutError):
            await ma.add_batch(builder1_2, tp1, 0.1)
        self.assertTrue(ma._waiter_future.done())
        self.assertEqual(len(ma._batches[tp1]), 1)

        # second batch gets added once the others are cleared out
        async def drain_later():
            await asyncio.sleep(0.1)
            ma.drain_by_nodes(ignore_nodes=[])

        drain_task = asyncio.create_task(drain_later())
        await ma.add_batch(builder1_2, tp1, 1)
        self.assertTrue(ma._waiter_future.done())
        self.assertEqual(len(ma._batches[tp0]), 0)
        self.assertEqual(len(ma._batches[tp1]), 1)
        await drain_task

    @run_until_complete
    async def test_batch_pending_batch_list(self):
        # In message accumulator we have _pending_batches list, that stores
        # batches when those are delivered to node. We must be sure we never
        # lose a batch during retries and that we don't produce duplicate batch
        # links in the process

        tp0 = TopicPartition("test-topic", 0)

        def mocked_leader_for_partition(tp):
            if tp == tp0:
                return 0
            return None

        cluster = ClusterMetadata(metadata_max_age_ms=10000)
        cluster.leader_for_partition = mock.MagicMock()
        cluster.leader_for_partition.side_effect = mocked_leader_for_partition

        ma = MessageAccumulator(cluster, 1000, 0, 1)
        fut1 = await ma.add_message(tp0, b"key", b"value", timeout=2)

        # Drain and Reenqueu
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        batch = batches[0][tp0]
        self.assertIn(batch, ma._pending_batches)
        self.assertFalse(ma._batches)
        self.assertFalse(fut1.done())

        ma.reenqueue(batch)
        self.assertEqual(batch.retry_count, 1)
        self.assertFalse(ma._pending_batches)
        self.assertIn(batch, ma._batches[tp0])
        self.assertFalse(fut1.done())

        # Drain and Reenqueu again. We check for repeated call
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(batches[0][tp0], batch)
        self.assertEqual(batch.retry_count, 2)
        self.assertIn(batch, ma._pending_batches)
        self.assertFalse(ma._batches)
        self.assertFalse(fut1.done())

        ma.reenqueue(batch)
        self.assertEqual(batch.retry_count, 2)
        self.assertFalse(ma._pending_batches)
        self.assertIn(batch, ma._batches[tp0])
        self.assertFalse(fut1.done())

        # Drain and mark as done. Check that no link to batch remained
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(batches[0][tp0], batch)
        self.assertEqual(batch.retry_count, 3)
        self.assertIn(batch, ma._pending_batches)
        self.assertFalse(ma._batches)
        self.assertFalse(fut1.done())

        if hasattr(batch.future, "_callbacks"):  # Vanilla asyncio
            self.assertEqual(len(batch.future._callbacks), 1)

        batch.done_noack()
        await asyncio.sleep(0.01)
        self.assertEqual(batch.retry_count, 3)
        self.assertFalse(ma._pending_batches)
        self.assertFalse(ma._batches)

    def _cluster(self, leaders):
        cluster = ClusterMetadata(metadata_max_age_ms=10000)
        cluster.leader_for_partition = mock.MagicMock(side_effect=leaders.get)
        return cluster

    async def _batch_size(self, value):
        tp = TopicPartition("test-topic", 0)
        ma = MessageAccumulator(self._cluster({tp: 0}), 1000, 0, 30)
        await ma.add_message(tp, None, value, timeout=2)
        return ma._batches[tp][0]._builder.size()

    async def _accumulator(self, leaders, value, max_request_size):
        ma = MessageAccumulator(
            self._cluster(leaders), 1000, 0, 30, max_request_size=max_request_size
        )
        for tp in leaders:
            await ma.add_message(tp, None, value, timeout=2)
        return ma

    @run_until_complete
    async def test_drain_by_nodes_respects_max_request_size(self):
        tps = [TopicPartition("test-topic", i) for i in range(3)]
        value = b"x" * 100
        # Room for exactly two batches, so a request may reach the limit
        limit = 2 * await self._batch_size(value)
        ma = await self._accumulator(dict.fromkeys(tps, 0), value, limit)

        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(list(batches[0]), tps[:2])

        # The batch that didn't fit stays queued for the next request
        self.assertEqual(len(ma._batches[tps[2]]), 1)
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(list(batches[0]), tps[2:])
        self.assertFalse(ma._batches)

    @run_until_complete
    async def test_drain_by_nodes_max_request_size_keeps_batch_order(self):
        tps = [TopicPartition("test-topic", i) for i in range(4)]
        small = b"x" * 100
        limit = 2 * await self._batch_size(small)
        # tps[3] is on another node
        leaders = dict.fromkeys(tps[:3], 0) | {tps[3]: 1}
        ma = MessageAccumulator(
            self._cluster(leaders), 1000, 0, 30, max_request_size=limit
        )
        await ma.add_message(tps[0], None, small, timeout=2)
        await ma.add_message(tps[1], None, b"x" * 200, timeout=2)
        await ma.add_message(tps[2], None, small, timeout=2)
        await ma.add_message(tps[3], None, small, timeout=2)

        # tps[1] doesn't fit next to tps[0]. tps[2] would, but mustn't
        # overtake it. Node 1's request is not affected
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(list(batches[0]), tps[:1])
        self.assertEqual(list(batches[1]), tps[3:])

        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(list(batches[0]), tps[1:2])
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(list(batches[0]), tps[2:3])
        self.assertFalse(ma._batches)

    @run_until_complete
    async def test_drain_by_nodes_without_max_request_size(self):
        tps = [TopicPartition("test-topic", i) for i in range(3)]
        ma = await self._accumulator(dict.fromkeys(tps, 0), b"x" * 100, None)

        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(list(batches[0]), tps)

    @run_until_complete
    async def test_drain_by_nodes_sends_oversized_batch_alone(self):
        tps = [TopicPartition("test-topic", i) for i in range(2)]
        value = b"x" * 100
        limit = await self._batch_size(value) - 1
        ma = await self._accumulator(dict.fromkeys(tps, 0), value, limit)

        # Each batch is larger than the limit, so each request carries one
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(list(batches[0]), tps[:1])
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(list(batches[0]), tps[1:])
        self.assertFalse(ma._batches)

    @run_until_complete
    async def test_drain_by_nodes_max_request_size_is_per_node(self):
        tps = [TopicPartition("test-topic", i) for i in range(4)]
        value = b"x" * 100
        limit = 2 * await self._batch_size(value)
        # Partitions alternate between nodes 0 and 1
        leaders = {tp: tp.partition % 2 for tp in tps}
        ma = await self._accumulator(leaders, value, limit)

        # Each node's request has its own limit, so all four batches fit
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(list(batches[0]), [tps[0], tps[2]])
        self.assertEqual(list(batches[1]), [tps[1], tps[3]])
        self.assertFalse(ma._batches)

    @run_until_complete
    async def test_drain_by_nodes_max_request_size_rotates_partitions(self):
        tps = [TopicPartition("test-topic", i) for i in range(3)]
        value = b"x" * 100
        limit = 2 * await self._batch_size(value)
        ma = await self._accumulator(dict.fromkeys(tps, 0), value, limit)

        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(list(batches[0]), tps[:2])

        # New data for the drained partitions must not starve tps[2]
        for tp in tps[:2]:
            await ma.add_message(tp, None, value, timeout=2)
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(list(batches[0]), [tps[2], tps[0]])
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(list(batches[0]), [tps[1]])

    @run_until_complete
    async def test_drain_by_nodes_max_request_size_retry_does_not_starve(self):
        tp0 = TopicPartition("test-topic", 0)
        tp1 = TopicPartition("test-topic", 1)
        value = b"x" * 100
        limit = await self._batch_size(value)
        ma = MessageAccumulator(
            self._cluster({tp0: 0, tp1: 0}), 1000, 0, 30, max_request_size=limit
        )
        await ma.add_message(tp0, None, value, timeout=2)
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        retried = batches[0][tp0]

        # While that batch is in flight, tp0 gets a newer batch and tp1 its
        # first. Then the batch fails and is queued again ahead of the newer one
        await ma.add_message(tp0, None, value, timeout=2)
        await ma.add_message(tp1, None, value, timeout=2)
        ma.reenqueue(retried)
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(list(batches[0]), [tp0])
        self.assertIs(batches[0][tp0], retried)

        # It fails again, but tp1 has waited and goes first
        ma.reenqueue(retried)
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertEqual(list(batches[0]), [tp1])
        batches, _ = ma.drain_by_nodes(ignore_nodes=[])
        self.assertIs(batches[0][tp0], retried)

    @run_until_complete
    async def test_fail_all_after_reenqueue_no_callback_error(self):
        loop = asyncio.get_running_loop()
        errors = []
        old_handler = loop.get_exception_handler()
        loop.set_exception_handler(lambda _loop, ctx: errors.append(ctx))
        try:
            tp = TopicPartition("test-topic", 0)
            ma = MessageAccumulator(self._cluster({tp: 0}), 1000, 0, 30)
            fut = await ma.add_message(tp, b"k", b"v", timeout=2)
            batches, _ = ma.drain_by_nodes(ignore_nodes=[])
            batch = batches[0][tp]

            # Move batch back to _batches (and out of _pending_batches) while
            # the done callback registered on the first drain is still attached.
            ma.reenqueue(batch)
            exc = RuntimeError("sender failed")
            ma.fail_all(exc)
            await asyncio.sleep(0)

            self.assertIsInstance(fut.exception(), RuntimeError)
            self.assertEqual(str(fut.exception()), "sender failed")
            batch._drain_waiter.exception()
            self.assertEqual(errors, [])
        finally:
            loop.set_exception_handler(old_handler)
