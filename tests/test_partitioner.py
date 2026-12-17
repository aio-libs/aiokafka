from types import SimpleNamespace

import pytest

from aiokafka.cluster import ClusterMetadata
from aiokafka.partitioner import DefaultPartitioner, murmur2
from aiokafka.producer import AIOKafkaProducer
from aiokafka.protocol.metadata import MetadataResponse_v0
from aiokafka.structs import PartitionMetadata


def test_producer_partitions_in_partition_id_order():
    cluster = ClusterMetadata()
    cluster.update_metadata(
        MetadataResponse_v0(
            [(0, "localhost", 9092)],
            [(0, "topic", [(0, 8, 0, [0], [0]), (0, 1, -1, [], [])])],
        )
    )
    key = b"example"
    expected = [1, 8][(murmur2(key) & 0x7FFFFFFF) % 2]
    for metadata in (cluster, cluster.with_partitions([])):
        producer = SimpleNamespace(
            _metadata=metadata, _partitioner=DefaultPartitioner()
        )
        assert (
            AIOKafkaProducer._partition(producer, "topic", None, key, None, key, None)
            == expected
        )

    updated = cluster.with_partitions([PartitionMetadata("topic", 0, 0, [0], [0], 0)])
    assert updated.partitioner_partitions("topic") == ([0, 1, 8], [0, 8])
    assert cluster.partitioner_partitions("topic") == ([1, 8], [8])


def test_default_partitioner():
    partitioner = DefaultPartitioner()
    all_partitions = available = list(range(100))
    # partitioner should return the same partition for the same key
    p1 = partitioner(b"foo", all_partitions, available)
    p2 = partitioner(b"foo", all_partitions, available)
    assert p1 == p2
    assert p1 in all_partitions

    # when key is None, choose one of available partitions
    assert partitioner(None, all_partitions, [123]) == 123

    # with fallback to all_partitions
    assert partitioner(None, all_partitions, []) in all_partitions


@pytest.mark.parametrize(
    "bytes_payload,partition_number",
    [
        (b"", 681),
        (b"a", 524),
        (b"ab", 434),
        (b"abc", 107),
        (b"123456789", 566),
        (b"\x00 ", 742),
    ],
)
def test_murmur2_java_compatibility(bytes_payload, partition_number):
    partitioner = DefaultPartitioner()
    all_partitions = available = list(range(1000))
    # compare with output from Kafka's org.apache.kafka.clients.producer.Partitioner
    assert partitioner(bytes_payload, all_partitions, available) == partition_number


def test_murmur2_not_ascii():
    # Verify no regression of murmur2() bug encoding py2 bytes that don't ascii encode
    murmur2(b"\xa4")
    murmur2(b"\x81" * 1000)
