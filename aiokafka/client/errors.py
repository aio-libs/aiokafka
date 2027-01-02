from aiokafka import errors

__all__ = [
    "GroupAuthorizationFailedError",
    "TopicAuthorizationFailedError",
    "TransactionalIdAuthorizationFailed",
]


class TopicAuthorizationFailedError(errors.TopicAuthorizationFailedError):
    """Authorization failed for one or more topics.

    ``unauthorized_topics`` contains the set of affected topic names.
    """

    def __init__(self, topics: str | set[str]) -> None:
        # Preserve the original str or set in args for backward compatibility.
        super().__init__(topics)
        self.unauthorized_topics = {topics} if isinstance(topics, str) else topics


class GroupAuthorizationFailedError(errors.GroupAuthorizationFailedError):
    """Authorization failed for the consumer group identified by ``group_id``."""

    def __init__(self, group_id: str) -> None:
        super().__init__(group_id)
        self.group_id = group_id


class TransactionalIdAuthorizationFailed(errors.TransactionalIdAuthorizationFailed):
    """Authorization failed for the producer identified by ``transactional_id``."""

    def __init__(self, transactional_id: str | None) -> None:
        super().__init__(transactional_id)
        self.transactional_id = transactional_id
