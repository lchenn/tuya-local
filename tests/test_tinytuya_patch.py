"""Tests for the tinytuya sub-device cid workaround."""

import tinytuya

from custom_components.tuya_local.helpers.tinytuya_patch import (
    apply_cid_space_patch,
    restore_cid,
)

GW_ID = "eb0000000000000000gwid"
KEY = "0123456789abcdef"


def _gateway():
    return tinytuya.Device(GW_ID, "127.0.0.1", KEY, version=3.4)


def test_restore_cid_puts_spaces_back():
    assert restore_cid(b'{"cid":"16351F42"}', "16 35 1F 42") == b'{"cid":"16 35 1F 42"}'


def test_restore_cid_leaves_other_payloads_alone():
    assert restore_cid(b'{"dps":{"1":"stop"}}', "16 35 1F 42") == (
        b'{"dps":{"1":"stop"}}'
    )


def test_status_query_keeps_spaced_cid():
    apply_cid_space_patch()
    sub = tinytuya.Device("16 35 1F 42", cid="16 35 1F 42", parent=_gateway())
    msg = sub.generate_payload(tinytuya.DP_QUERY)
    assert b'"cid":"16 35 1F 42"' in msg.payload
    assert b"16351F42" not in msg.payload


def test_control_command_keeps_spaced_cid():
    apply_cid_space_patch()
    sub = tinytuya.Device("16 35 1F 42", cid="16 35 1F 42", parent=_gateway())
    msg = sub.generate_payload(tinytuya.CONTROL, {"1": "stop"})
    assert b'"cid":"16 35 1F 42"' in msg.payload
    assert b'"1":"stop"' in msg.payload


def test_cid_without_spaces_is_unchanged():
    apply_cid_space_patch()
    sub = tinytuya.Device("a1b2c3d4", cid="a1b2c3d4", parent=_gateway())
    msg = sub.generate_payload(tinytuya.DP_QUERY)
    assert b'"cid":"a1b2c3d4"' in msg.payload


def test_patch_is_idempotent():
    apply_cid_space_patch()
    patched = tinytuya.Device.generate_payload
    apply_cid_space_patch()
    assert tinytuya.Device.generate_payload is patched
