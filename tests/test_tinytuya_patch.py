"""Tests for the tinytuya sub-device cid workaround."""

import json

import tinytuya

from custom_components.tuya_local.helpers.tinytuya_patch import (
    apply_cid_space_patch,
    restore_cid,
)

GW_ID = "eb0000000000000000gwid"
KEY = "0123456789abcdef"
CID = "16 35 1F 42"


def _gateway():
    return tinytuya.Device(GW_ID, "127.0.0.1", KEY, version=3.4)


def _sub(cid=CID):
    apply_cid_space_patch()
    return tinytuya.Device(cid, cid=cid, parent=_gateway())


def test_restore_cid_query_gets_spaces_and_ctype():
    assert json.loads(restore_cid(b'{"cid":"16351F42"}', CID)) == {
        "cid": CID,
        "ctype": 0,
    }


def test_restore_cid_output_is_compact():
    assert restore_cid(b'{"cid":"16351F42"}', CID) == (
        b'{"cid":"16 35 1F 42","ctype":0}'
    )


def test_restore_cid_keeps_existing_ctype():
    out = json.loads(restore_cid(b'{"cid":"16351F42","ctype":1}', CID))
    assert out["ctype"] == 1


def test_restore_cid_nested_data_and_no_extra_ctype():
    payload = b'{"protocol":5,"data":{"cid":"16351F42","ctype":0,"dps":{"1":"stop"}}}'
    out = json.loads(restore_cid(payload, CID))
    assert out["data"]["cid"] == CID
    assert "ctype" not in out


def test_restore_cid_leaves_other_payloads_alone():
    assert json.loads(restore_cid(b'{"dps":{"1":"stop"}}', CID)) == {
        "dps": {"1": "stop"}
    }


def test_restore_cid_non_json_falls_back_to_replace():
    assert restore_cid(b'x"16351F42"x', CID) == b'x"16 35 1F 42"x'


def test_status_query_keeps_spaced_cid_and_adds_ctype():
    msg = _sub().generate_payload(tinytuya.DP_QUERY)
    out = json.loads(msg.payload)
    assert out["cid"] == CID
    assert out["ctype"] == 0


def test_control_command_keeps_spaced_cid():
    msg = _sub().generate_payload(tinytuya.CONTROL, {"1": "stop"})
    assert CID.encode() in msg.payload
    assert b'"1":"stop"' in msg.payload
    assert b"16351F42" not in msg.payload


def test_cid_without_spaces_is_unchanged():
    msg = _sub("a1b2c3d4").generate_payload(tinytuya.DP_QUERY)
    assert msg.payload == b'{"cid":"a1b2c3d4"}'


def test_patch_is_idempotent():
    apply_cid_space_patch()
    patched = tinytuya.Device.generate_payload
    apply_cid_space_patch()
    assert tinytuya.Device.generate_payload is patched


class _Child:
    cid = CID


def _unvalid():
    return {
        "Error": "Invalid JSON Response from Device",
        "Err": "900",
        "Payload": "json obj data unvalid",
    }


def test_unvalid_error_is_attributed_to_waiting_child():
    from custom_components.tuya_local.helpers.tinytuya_patch import (
        attribute_unvalid_error,
    )

    assert attribute_unvalid_error(_unvalid(), _Child())["cid"] == CID


def test_unvalid_error_not_attributed_without_child_or_spaces():
    from custom_components.tuya_local.helpers.tinytuya_patch import (
        attribute_unvalid_error,
    )

    assert "cid" not in attribute_unvalid_error(_unvalid(), None)

    class Plain:
        cid = "a1b2c3d4"

    assert "cid" not in attribute_unvalid_error(_unvalid(), Plain())


def test_other_errors_and_data_untouched():
    from custom_components.tuya_local.helpers.tinytuya_patch import (
        attribute_unvalid_error,
    )

    other = {"Err": "900", "Payload": "devid not found"}
    assert "cid" not in attribute_unvalid_error(other, _Child())
    data = {"dps": {"2": 98}, "cid": "x"}
    assert attribute_unvalid_error(data, _Child())["cid"] == "x"


def test_process_message_wrapper_tracks_waiting_child():
    apply_cid_space_patch()
    gw = _gateway()
    sub = tinytuya.Device(CID, cid=CID, parent=gw)
    gw._process_message(None, None, sub)
    assert gw._tuya_local_waiting_child is None
