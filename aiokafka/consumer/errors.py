from aiokafka import errors
from aiokafka.structs import TopicPartition

__all__ = ["NoOffsetForPartitionError", "OffsetOutOfRangeError"]


class OffsetOutOfRangeError(errors.OffsetOutOfRangeError):
    """The offsets of one or more partitions are out of range.

    ``offsets`` maps each affected partition to its invalid offset.
    """

    def __init__(self, offsets: dict[TopicPartition, int]) -> None:
        super().__init__(offsets)
        self.offsets = offsets


class NoOffsetForPartitionError(errors.NoOffsetForPartitionError):
    """There is no stored offset for a partition.

    ``partitions`` contains the set of affected partitions.
    """

    def __init__(self, partition: TopicPartition) -> None:
        super().__init__(partition)
        self.partitions = {partition}
