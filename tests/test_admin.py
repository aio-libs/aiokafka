import asyncio
from unittest import mock

import pytest

from aiokafka.admin import AIOKafkaAdminClient, NewPartitions, NewTopic, RecordsToDelete
from aiokafka.admin.config_resource import ConfigResource, ConfigResourceType
from aiokafka.consumer import AIOKafkaConsumer
from aiokafka.errors import NotControllerError
from aiokafka.producer import AIOKafkaProducer
from aiokafka.protocol.admin import (
    CreatePartitionsResponse_v1,
    CreateTopicsResponse_v3,
    DeleteTopicsResponse_v3,
    DescribeGroupsResponse_v3,
)
from aiokafka.structs import BrokerMetadata, TopicPartition

from ._testutil import KafkaIntegrationTestCase, kafka_versions, run_until_complete


class TestAdmin(KafkaIntegrationTestCase):
    async def create_admin(self):
        admin = AIOKafkaAdminClient(bootstrap_servers=self.hosts)
        await admin.start()
        self.add_cleanup(admin.close)
        return admin

    @run_until_complete
    async def test_metadata(self):
        admin = await self.create_admin()
        metadata = await admin._get_cluster_metadata()
        assert metadata.brokers is not None
        assert metadata.topics is not None
        assert len(metadata.brokers) == 1

    @run_until_complete
    async def test_create_topics(self):
        admin = await self.create_admin()
        resp = await admin.create_topics([NewTopic(self.topic, 1, 1)])
        assert resp.topic_errors is not None
        assert len(resp.topic_errors) == 1
        topic, error_code, error = resp.topic_errors[0]
        assert topic == self.topic
        assert error_code == 0
        assert not error

    @run_until_complete
    async def test_list_topics(self):
        admin = await self.create_admin()
        topic_names = {self.random_topic_name(), self.random_topic_name()}
        topics = [NewTopic(tn, 1, 1) for tn in topic_names]
        await admin.create_topics(topics)
        actual = await admin.list_topics()
        assert set(actual) >= topic_names

    @run_until_complete
    async def test_delete_topics(self):
        admin = await self.create_admin()
        resp = await admin.create_topics([NewTopic(self.topic, 1, 1)])
        assert resp.topic_errors[0][2] is None
        topics = await admin.list_topics()
        assert self.topic in topics
        resp = await admin.delete_topics([self.topic])
        errors = resp.topic_error_codes
        assert len(errors) == 1
        topic, error_code = errors[0]
        assert topic == self.topic
        assert error_code == 0
        topics = await admin.list_topics()
        assert self.topic not in topics

    @run_until_complete
    async def test_describe_configs_topic(self):
        admin = await self.create_admin()
        await admin.create_topics([NewTopic(self.topic, 1, 1)])
        cr = ConfigResource(ConfigResourceType.TOPIC, self.topic)
        resp = await admin.describe_configs([cr])
        assert len(resp) == 1
        assert len(resp[0].resources) == 1
        config_resource = resp[0].resources[0]
        error_code, error_message, resource_type, resource_name, *_ = config_resource
        assert error_code == 0
        assert not error_message  # None or "" depending on kafka version
        assert resource_type == ConfigResourceType.TOPIC
        assert resource_name == self.topic

    @run_until_complete
    async def test_describe_configs_broker(self):
        admin = await self.create_admin()
        [broker_id] = admin._client.cluster._brokers.keys()
        cr = ConfigResource(ConfigResourceType.BROKER, broker_id)
        resp = await admin.describe_configs([cr])
        assert len(resp) == 1
        assert len(resp[0].resources) == 1
        config_resource = resp[0].resources[0]
        error_code, error_message, resource_type, resource_name, *_ = config_resource
        assert error_code == 0
        assert not error_message  # None or "" depending on kafka version
        assert resource_type == ConfigResourceType.BROKER
        assert resource_name == str(broker_id)

    @run_until_complete
    async def test_alter_configs(self):
        admin = await self.create_admin()
        await admin.create_topics([NewTopic(self.topic, 1, 1)])
        cr = ConfigResource(
            ConfigResourceType.TOPIC, self.topic, {"cleanup.policy": "delete"}
        )
        await admin.alter_configs([cr])
        new_configs_resp = await admin.describe_configs([cr])
        assert len(new_configs_resp) == 1
        assert len(new_configs_resp[0].resources) == 1
        config_entries = new_configs_resp[0].resources[0][4]
        assert len(config_entries) == 1
        name, value, *_ = config_entries[0]
        assert name == "cleanup.policy"
        assert value == "delete"

    @run_until_complete
    async def test_describe_cluster(self):
        admin = await self.create_admin()
        [broker_id] = admin._client.cluster._brokers.keys()
        resp = await admin.describe_cluster()
        assert len(resp["brokers"]) == 1
        assert resp["brokers"][0]["node_id"] == broker_id

    @run_until_complete
    async def test_create_partitions(self):
        admin = await self.create_admin()
        await admin.create_topics([NewTopic(self.topic, 1, 1)])
        old_desc = await admin.describe_topics([self.topic])
        old_partitions = {p["partition"] for p in old_desc[0]["partitions"]}
        assert len(old_partitions) == 1

        new_part = NewPartitions(total_count=2)
        await admin.create_partitions({self.topic: new_part})
        new_desc = await admin.describe_topics([self.topic])
        new_partitions = {p["partition"] for p in new_desc[0]["partitions"]}
        assert len(new_partitions) == 2
        assert new_partitions > old_partitions

    @run_until_complete
    async def test_list_consumer_groups(self):
        admin = await self.create_admin()
        group_id = f"group-{self.id()}"
        consumer = AIOKafkaConsumer(
            self.topic, group_id=group_id, bootstrap_servers=self.hosts
        )
        await consumer.start()
        self.add_cleanup(consumer.stop)
        await asyncio.sleep(0.1)  # Otherwise we can get GroupLoadInProgressError

        resp = await admin.list_consumer_groups()
        assert len(resp) >= 1  # There can be group left from other test
        groups = [group for group, *_ in resp]
        assert group_id in groups

    @run_until_complete
    async def test_describe_consumer_groups(self):
        admin = await self.create_admin()
        group_id = f"group-{self.id()}"
        consumer = AIOKafkaConsumer(
            self.topic, group_id=group_id, bootstrap_servers=self.hosts
        )
        await consumer.start()
        self.add_cleanup(consumer.stop)

        resp = await admin.describe_consumer_groups([group_id])
        assert len(resp) == 1
        assert len(resp[0].groups) == 1
        error_code, group, *_ = resp[0].groups[0]
        assert error_code == 0
        assert group == group_id

    @kafka_versions(">=2.3.0")
    @run_until_complete
    async def test_describe_multiple_consumer_groups_v3(self):
        admin = await self.create_admin()
        group_ids = [f"group-{self.id()}-{i}" for i in range(2)]
        for group_id in group_ids:
            consumer = AIOKafkaConsumer(
                self.topic, group_id=group_id, bootstrap_servers=self.hosts
            )
            await consumer.start()
            self.add_cleanup(consumer.stop)

        # Both groups must be in one response to expose decoding v3 as v2.
        # Regression for https://github.com/aio-libs/aiokafka/issues/1212
        coordinators = {
            await admin.find_coordinator(group_id) for group_id in group_ids
        }
        assert len(coordinators) == 1
        [coordinator_id] = coordinators

        for include_authorized_operations in (False, True):
            with self.subTest(
                include_authorized_operations=include_authorized_operations
            ):
                responses = await admin.describe_consumer_groups(
                    group_ids,
                    group_coordinator_id=coordinator_id,
                    include_authorized_operations=include_authorized_operations,
                )
                assert len(responses) == 1
                response = responses[0]
                assert isinstance(response, DescribeGroupsResponse_v3)
                assert len(response.groups) == len(group_ids)
                assert {group[1] for group in response.groups} == set(group_ids)
                for group in response.groups:
                    (
                        error_code,
                        _group_id,
                        _state,
                        _protocol_type,
                        _protocol,
                        _members,
                        authorized_operations,
                    ) = group
                    assert error_code == 0
                    assert isinstance(authorized_operations, int)

    @run_until_complete
    async def test_list_consumer_group_offsets(self):
        admin = await self.create_admin()
        group_id = f"group-{self.id()}"

        consumer = AIOKafkaConsumer(
            self.topic,
            group_id=group_id,
            bootstrap_servers=self.hosts,
            enable_auto_commit=False,
        )
        await consumer.start()
        self.add_cleanup(consumer.stop)

        async with AIOKafkaProducer(bootstrap_servers=self.hosts) as producer:
            await producer.send_and_wait(self.topic, b"some-message")
            await producer.send_and_wait(self.topic, b"other-message")

        msg = await consumer.getone()
        await consumer.commit()
        resp = await admin.list_consumer_group_offsets(group_id)
        tp = TopicPartition(msg.topic, msg.partition)
        assert resp[tp].offset == msg.offset + 1
        resp = await admin.list_consumer_group_offsets(group_id, partitions=[tp])
        assert resp[tp].offset == msg.offset + 1

    @kafka_versions(">=1.1.0")
    @run_until_complete
    async def test_delete_records(self):
        admin = await self.create_admin()

        await admin.create_topics([NewTopic(self.topic, 1, 1)])

        async with AIOKafkaProducer(bootstrap_servers=self.hosts) as producer:
            first_message = await producer.send_and_wait(
                self.topic, partition=0, value=b"some-message"
            )
            await producer.send_and_wait(
                self.topic, partition=0, value=b"other-message"
            )

        await admin.delete_records(
            {
                TopicPartition(self.topic, 0): RecordsToDelete(
                    before_offset=first_message.offset + 1
                )
            }
        )

        consumer = AIOKafkaConsumer(
            self.topic,
            bootstrap_servers=self.hosts,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        await consumer.start()
        self.add_cleanup(consumer.stop)

        msg = await consumer.getone()
        assert msg.value == b"other-message"


@pytest.mark.parametrize(
    ("method", "argument", "response_type", "error_details"),
    [
        ("create_topics", [NewTopic("topic", 1, 1)], CreateTopicsResponse_v3, (None,)),
        ("delete_topics", ["topic"], DeleteTopicsResponse_v3, ()),
        (
            "create_partitions",
            {"topic": NewPartitions(2)},
            CreatePartitionsResponse_v1,
            (None,),
        ),
    ],
)
async def test_retry_with_new_controller(
    method, argument, response_type, error_details
):
    admin = AIOKafkaAdminClient()
    cluster = admin._client.cluster
    cluster.controller = BrokerMetadata(1, "host1", 9092, None)

    async def update_metadata():
        cluster.controller = BrokerMetadata(2, "host2", 9092, None)

    async def send(node_id, request):
        error_code = 0 if node_id == 2 else NotControllerError.errno
        return response_type(0, [("topic", error_code, *error_details)])

    with (
        mock.patch.object(admin._client, "ready", return_value=True),
        mock.patch.object(admin._client, "force_metadata_update", update_metadata),
        mock.patch.object(admin._client, "send", side_effect=send) as send_mock,
    ):
        response = await getattr(admin, method)(argument)

    assert [call.args[0] for call in send_mock.await_args_list] == [1, 2]
    assert response == response_type(0, [("topic", 0, *error_details)])


async def test_no_retry_without_new_controller():
    admin = AIOKafkaAdminClient()
    cluster = admin._client.cluster
    cluster.controller = BrokerMetadata(1, "host1", 9092, None)
    not_controller = DeleteTopicsResponse_v3(0, [("topic", NotControllerError.errno)])

    async def update_metadata():
        cluster.controller = None

    with (
        mock.patch.object(admin._client, "ready", return_value=True),
        mock.patch.object(admin._client, "force_metadata_update", update_metadata),
        mock.patch.object(admin._client, "send", return_value=not_controller),
    ):
        assert await admin.delete_topics(["topic"]) == not_controller
