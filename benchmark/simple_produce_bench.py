import argparse
import asyncio
import signal
from aiokafka import AIOKafkaProducer
from collections import Counter
import random

from aiokafka.partitioner import DefaultPartitioner, RoundRobinPartitioner


class Benchmark:

    def __init__(self, args):
        self._num = args.num
        self._size = args.size
        self._topic = args.topic
        self._producer_kwargs = dict(
            linger_ms=args.linger_ms,
            max_batch_size=args.batch_size,
            bootstrap_servers=args.broker_list,
        )
        if args.enable_idempotence:
            self._producer_kwargs['enable_idempotence'] = True

        if args.transactional_id:
            self._producer_kwargs['transactional_id'] = args.transactional_id
            self._is_transactional = True
        else:
            self._is_transactional = False

        if args.partitioner == "default":
            self._producer_kwargs["partitioner"] = DefaultPartitioner()
        elif args.partitioner == "round-robin":
            self._producer_kwargs["partitioner"] = RoundRobinPartitioner()

        if args.key:
            self._key = b"abc"
        else:
            self._key = None

        self.transaction_size = args.transaction_size

        self._partition = args.partition if args.partition != -1 else None
        self._stats_interval = 1
        self._stats = [Counter()]

    async def _stats_report(self, start):
        loop = asyncio.get_running_loop()
        interval = self._stats_interval
        i = 1
        try:
            while True:
                await asyncio.sleep(
                    (start + i * interval) - loop.time())
                stats = self._stats[-1]
                self._stats.append(Counter())
                i += 1
                print(
                    "Produced {stats[count]} messages in {interval} second(s)."
                    .format(stats=stats, interval=interval)
                )
        except asyncio.CancelledError:
            stats = sum(self._stats, Counter())
            total_time = loop.time() - start
            print(
                "Total produced {stats[count]} messages in "
                "{time:.2f} second(s). Avg {avg} m/s".format(
                    stats=stats,
                    time=total_time,
                    avg=stats['count'] // total_time
                )
            )

    async def bench_simple(self):
        payload = bytearray(b"m" * self._size)
        topic = self._topic
        partition = self._partition
        loop = asyncio.get_running_loop()

        producer = AIOKafkaProducer(**self._producer_kwargs)
        await producer.start()

        # We start from after producer connect
        reporter_task = loop.create_task(self._stats_report(loop.time()))
        transaction_size = self.transaction_size

        try:
            if not self._is_transactional:
                for i in range(self._num):
                    # payload[i % self._size] = random.randint(0, 255)
                    await producer.send(topic, payload, partition=partition, key=self._key)
                    self._stats[-1]['count'] += 1
            else:
                for i in range(self._num // transaction_size):
                    # payload[i % self._size] = random.randint(0, 255)
                    async with producer.transaction():
                        for _ in range(transaction_size):
                            await producer.send(
                                topic, payload, partition=partition)
                            self._stats[-1]['count'] += 1
        except asyncio.CancelledError:
            pass
        finally:
            await producer.stop()
            reporter_task.cancel()
            await reporter_task


def parse_args():
    parser = argparse.ArgumentParser(
        description='Benchmark for maximum throughput to broker on produce')
    parser.add_argument(
        '-b', '--broker-list', default="localhost:9092",
        help='List of bootstrap servers. Default {default}.')
    parser.add_argument(
        '-n', '--num', type=int, default=100000,
        help='Number of messagess to send. Default {default}.')
    parser.add_argument(
        '-s', '--size', type=int, default=100,
        help='Size of message payload in bytes. Default {default}.')
    parser.add_argument(
        '--batch-size', type=int, default=16384,
        help='`max_batch_size` attr of Producer. Default {default}.')
    parser.add_argument(
        '--linger-ms', type=int, default=0,
        help='`linger_ms` attr of Producer. Default {default}.')
    parser.add_argument(
        '--topic', default="test",
        help='Topic to produce messages to. Default {default}.')
    parser.add_argument(
        '--partition', type=int, default=0,
        help='Partition to produce messages to. Default {default}. Set to -1 to omit.')
    parser.add_argument(
        '--uvloop', action='store_true',
        help='Use uvloop instead of asyncio default loop.')
    parser.add_argument(
        '--enable-idempotence', action='store_true',
        help='If producer should be set up with `enable_idempotence`')
    parser.add_argument(
        '--transactional-id',
        help='To enable transactional producer')
    parser.add_argument(
        '--transaction-size', type=int, default=100,
        help='Number of messages in transaction')
    parser.add_argument(
        '--partitioner', type=str, default="default", choices=["default", "round-robin"],
        help='Partitioner, either `default` or `round-robin`')
    parser.add_argument(
        '--key', action='store_true',
        help='Whether to use a partitioning key')
    return parser.parse_args()


def main():
    args = parse_args()
    if args.uvloop:
        import uvloop
        asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())

    asyncio.run(Benchmark(args).bench_simple())


if __name__ == "__main__":
    main()
