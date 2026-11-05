# Copyright (c) 2026, Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl/.

import base64
import copy
import json

import pytest

from common.ocihelpers.stream import DataEnablementStream


def encode(value, layers, padded=True):
    for _ in range(layers):
        value = base64.b64encode(value)
        if not padded:
            value = value.rstrip(b"=")
    return value.decode("ascii")


@pytest.mark.parametrize("layers", [1, 2])
@pytest.mark.parametrize("padded", [True, False])
@pytest.mark.parametrize("data", ['{"id": "identity-1", "name": "José"}', {"id": "identity-1", "name": "José"}])
def test_connector_decoder_accepts_one_or_two_layers(layers, padded, data):
    payload = {"headers": {"messageType": "IDENTITY"}, "data": data}
    messages = [{"offset": 12, "value": encode(json.dumps(payload, ensure_ascii=False).encode(), layers, padded)}]

    result = DataEnablementStream.decode_connector_hub_source_stream_messages(messages)

    assert result == [
        {"offset": 12, "value": {"headers": {"messageType": "IDENTITY"}, "data": {"id": "identity-1", "name": "José"}}}
    ]


def test_connector_decoder_accepts_mixed_encoding_in_a_batch():
    messages = [{"value": encode(b'{"headers": {}, "data": "{}"}', layers)} for layers in (1, 2)]

    assert DataEnablementStream.decode_connector_hub_source_stream_messages(messages) == [
        {"value": {"headers": {}, "data": {}}},
        {"value": {"headers": {}, "data": {}}},
    ]


@pytest.mark.parametrize(
    "value,stage",
    [
        ("%%%", "layer 1"),
        (encode(b'{"headers": {}}', 1) + "!", "layer 1"),
        (encode(b"\xb5", 1), "layer 1"),
        (encode(b"\xb5", 2), "layer 2"),
        (encode(b"not-json", 2), "layer 2"),
        (encode(b'{"headers": {}}', 3), "layer 2"),
        (encode(b"[]", 1), "JSON object"),
        (encode(b'{"data": "not-json"}', 1), "data"),
    ],
)
def test_connector_decoder_rejects_invalid_message_without_replacing_value(value, stage):
    messages = [{"value": encode(b'{"headers": {}}', 1)}, {"value": value}]
    original = copy.deepcopy(messages[1])

    with pytest.raises(ValueError, match=f"message 1.*{stage}"):
        DataEnablementStream.decode_connector_hub_source_stream_messages(messages)

    assert messages[1] == original
