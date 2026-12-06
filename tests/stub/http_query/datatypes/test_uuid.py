from __future__ import annotations

import uuid

from nutkit import protocol as types
from nutkit.protocol import as_cypher_type
from tests.stub.http_query.datatypes._test_case import HttpDataTypeTestCase
from tests.stub.http_query.shared import http_types
from tests.stub.http_query.shared.http_types import ProtocolVersion

UUIDS = (
    uuid.UUID("00000000000000000000000000000000"),
    uuid.UUID("ffffffffffffffffffffffffffffffff"),
    uuid.UUID("0102030405060708090a0b0c0d0e0f12"),
    uuid.uuid4(),
)


class TestUuid(HttpDataTypeTestCase):
    required_features = (types.Feature.HTTP_QUERY_API_TYPE_UUID,)

    def test_uuid(self):
        with self.server() as server:
            for value in UUIDS:
                with self.subTest(value=str(value)):
                    self._echo_session_run(
                        server,
                        as_cypher_type(value),
                        http_types.Uuid(value),
                        protocol_version=ProtocolVersion.V1_2,
                    )

    def test_uuid_in_list(self):
        with self.server() as server:
            self._echo_session_run(
                server,
                as_cypher_type(list(UUIDS)),
                http_types.List(http_types.Uuid(value) for value in UUIDS),
                protocol_version=ProtocolVersion.V1_2,
            )

    def test_uuid_in_map(self):
        with self.server() as server:
            for value in UUIDS:
                with self.subTest(value=str(value)):
                    self._echo_session_run(
                        server,
                        as_cypher_type({"key": value}),
                        http_types.Map({"key": http_types.Uuid(value)}),
                        protocol_version=ProtocolVersion.V1_2,
                    )

    def test_uuid_as_node_property(self):
        with self.server() as server:
            for value in UUIDS:
                with self.subTest(value=str(value)):
                    cypher_value = types.CypherNode(
                        id=as_cypher_type(0),
                        labels=as_cypher_type(["Thing"]),
                        props=as_cypher_type({"uuid": value}),
                        elementId=as_cypher_type("0:node:0"),
                    )
                    self._receive_session_run(
                        server,
                        cypher_value,
                        http_types.HttpType.from_cypher_type(cypher_value),
                        protocol_version=ProtocolVersion.V1_2,
                    )
