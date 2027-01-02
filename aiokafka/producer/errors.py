from aiokafka import errors


class InvalidProducerEpoch(errors.InvalidProducerEpoch, errors.ProducerFenced):
    """Compatibility layer for producers that historically raised ProducerFenced
    for INVALID_PRODUCER_EPOCH, pending support for producer epoch recovery.
    """

    def __init__(
        self,
        msg: str = (
            "There is a newer producer using the same transactional_id or "
            "transaction timeout occurred (check that processing time is "
            "below transaction_timeout_ms)"
        ),
    ) -> None:
        super().__init__(msg)
