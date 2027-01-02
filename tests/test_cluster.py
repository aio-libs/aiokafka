from aiokafka.cluster import ClusterMetadata
from aiokafka.protocol.metadata import MetadataResponse_v0
from aiokafka.structs import PartitionMetadata, TopicPartition


def test_empty_broker_list():
    cluster = ClusterMetadata()
    assert len(cluster.brokers()) == 0

    cluster.update_metadata(
        MetadataResponse_v0([(0, "foo", 12), (1, "bar", 34)], []),
    )
    assert len(cluster.brokers()) == 2

    # empty broker list response should be ignored
    cluster.update_metadata(
        MetadataResponse_v0(
            [],  # empty brokers
            [(17, "foo", []), (17, "bar", [])],  # topics w/ error
        )
    )
    assert len(cluster.brokers()) == 2


def test_request_update_expecting_success():
    cluster = ClusterMetadata()
    updated_cluster = cluster.request_update()
    cluster.update_metadata(
        MetadataResponse_v0([(0, "foo", 12), (1, "bar", 34)], []),
    )
    assert updated_cluster.result() == cluster


def test_request_update_expecting_failure():
    cluster = ClusterMetadata()
    updated_cluster = cluster.request_update()
    test_metadata = MetadataResponse_v0(
        [],  # empty brokers
        [(17, "foo", []), (17, "bar", [])],  # topics w/ error
    )
    cluster.update_metadata(test_metadata)
    assert updated_cluster.exception() is not None


def test_with_partitions_adds_a_new_topic():
    cluster = ClusterMetadata()
    partition = PartitionMetadata("events", 0, 1, [1], [1], None)

    updated = cluster.with_partitions([partition])

    assert updated.partitions_for_topic("events") == {0}
    assert updated.partitions_for_broker(1) == {TopicPartition("events", 0)}
    assert cluster.partitions_for_topic("events") is None
    assert cluster.partitions_for_broker(1) is None


def test_with_partitions_updates_broker_assignments():
    cluster = ClusterMetadata()
    cluster.update_metadata(
        MetadataResponse_v0(
            [(0, "foo", 12), (1, "bar", 34)],
            [(0, "events", [(0, 0, 0, [0, 1], [0, 1]), (0, 1, 0, [0], [0])])],
        )
    )
    moved = TopicPartition("events", 0)
    offline = TopicPartition("events", 1)

    updated = cluster.with_partitions(
        [
            PartitionMetadata("events", 0, 1, [0, 1], [0, 1], None),
            PartitionMetadata("events", 1, -1, [0], [], None),
        ]
    )

    assert updated.leader_for_partition(moved) == 1
    assert updated.leader_for_partition(offline) == -1
    assert updated.partitions_for_broker(0) is None
    assert updated.partitions_for_broker(1) == {moved}
    assert cluster.partitions_for_broker(0) == {moved, offline}
    assert cluster.partitions_for_broker(1) is None
