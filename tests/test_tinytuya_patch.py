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


def test_gateway_io_lock_is_shared_and_reentrant():
    from custom_components.tuya_local.helpers.tinytuya_patch import gateway_io_lock

    gw = _gateway()
    lock = gateway_io_lock(gw)
    assert gateway_io_lock(gw) is lock
    with lock:
        with lock:  # re-entrant: nested tinytuya calls must not deadlock
            pass


def test_child_call_waits_for_gateway_lock(mocker):
    """A sub-device call cannot touch the socket while another holds it."""
    import threading
    import time

    from custom_components.tuya_local.helpers.tinytuya_patch import gateway_io_lock

    apply_cid_space_patch()
    gw = tinytuya.Device(GW_ID, "127.0.0.1", KEY, version=3.4, connection_timeout=1)
    gw.set_socketRetryLimit(1)
    mocker.patch.object(gw, "_get_socket", return_value=False)  # no real socket
    sub = tinytuya.Device(CID, cid=CID, parent=gw)
    done = threading.Event()
    held = threading.Event()
    release = threading.Event()

    def holder():
        with gateway_io_lock(gw):
            held.set()
            release.wait(5)

    def caller():
        sub._send_receive(None)  # delegates to the gateway; fails fast, no device
        done.set()

    h = threading.Thread(target=holder)
    h.start()
    held.wait(2)
    c = threading.Thread(target=caller)
    c.start()
    time.sleep(0.3)
    assert not done.is_set()  # blocked behind the holder
    release.set()
    h.join()
    c.join(10)
    assert done.is_set()


def test_pop_child_message_returns_only_own_message():
    from custom_components.tuya_local.helpers.tinytuya_patch import pop_child_message

    gw = _gateway()
    a = tinytuya.Device("11 11", cid="11 11", parent=gw)
    b = tinytuya.Device("22 22", cid="22 22", parent=gw)
    gw.received_wrong_cid_queue = [(a, {"dps": {"2": 1}}), (b, {"dps": {"2": 2}})]

    assert pop_child_message(gw, b) == {"dps": {"2": 2}}
    assert pop_child_message(gw, b) is None
    assert gw.received_wrong_cid_queue == [(a, {"dps": {"2": 1}})]


def test_pop_child_message_never_blocks_when_gateway_busy():
    import threading

    from custom_components.tuya_local.helpers.tinytuya_patch import (
        gateway_io_lock,
        pop_child_message,
    )

    gw = _gateway()
    a = tinytuya.Device("11 11", cid="11 11", parent=gw)
    gw.received_wrong_cid_queue = [(a, {"dps": {}})]
    held = threading.Event()
    release = threading.Event()

    def hold():
        with gateway_io_lock(gw):
            held.set()
            release.wait(2)

    t = threading.Thread(target=hold)
    t.start()
    held.wait(2)
    assert pop_child_message(gw, a) is None
    release.set()
    t.join()
    assert pop_child_message(gw, a) == {"dps": {}}


def test_connect_backoff_grows_and_caps():
    from custom_components.tuya_local.helpers.tinytuya_patch import (
        CONNECT_BACKOFF_MAX,
        CONNECT_BACKOFF_MIN,
        connect_backoff,
    )

    assert connect_backoff(0) == 0
    assert connect_backoff(1) == 0
    assert connect_backoff(2) == CONNECT_BACKOFF_MIN
    assert connect_backoff(3) == CONNECT_BACKOFF_MIN * 2
    assert connect_backoff(50) == CONNECT_BACKOFF_MAX


def _mock_connect(mocker):
    """Make tinytuya's sockets refuse connections; return the connect mock."""
    sock_cls = mocker.patch("tinytuya.core.XenonDevice.socket.socket")
    connect = sock_cls.return_value.connect
    connect.side_effect = ConnectionRefusedError("refused")
    return connect


def _failing_gateway(mocker):
    """A patched gateway with one sub-device whose connects are refused."""
    sub = _sub()
    gw = sub.parent
    gw.set_socketRetryLimit(1)
    gw.set_socketRetryDelay(0)
    connect = _mock_connect(mocker)
    return gw, sub, connect


def test_gateway_reconnects_are_throttled(mocker):
    gw, sub, connect = _failing_gateway(mocker)

    # The first failure is retried at once; the second starts the backoff.
    assert gw._get_socket(False) is not True
    assert gw._get_socket(False) is not True
    assert connect.call_count == 2

    # Every sub-device request during the backoff fails fast without
    # opening another connection to the gateway.
    for _ in range(20):
        assert sub.status()["Err"] in ("901", "905")
    assert connect.call_count == 2


def test_gateway_retries_after_backoff_and_resets_on_success(mocker):
    from custom_components.tuya_local.helpers import tinytuya_patch

    gw, sub, connect = _failing_gateway(mocker)
    clock = mocker.patch.object(tinytuya_patch.time, "monotonic", return_value=100.0)

    gw._get_socket(False)
    gw._get_socket(False)
    gw._get_socket(False)
    assert connect.call_count == 2

    clock.return_value = 100.0 + tinytuya_patch.CONNECT_BACKOFF_MIN + 0.1
    gw._get_socket(False)
    assert connect.call_count == 3
    # The next failure doubles the wait.
    clock.return_value += tinytuya_patch.CONNECT_BACKOFF_MIN + 0.1
    gw._get_socket(False)
    assert connect.call_count == 3

    connect.side_effect = None
    mocker.patch.object(gw, "_negotiate_session_key", return_value=True)
    clock.return_value += tinytuya_patch.CONNECT_BACKOFF_MAX
    assert gw._get_socket(False) is True
    assert gw._tuya_local_connect_failures == 0
    gw.socket = None
    assert gw._get_socket(False) is True


def test_plain_device_connects_are_not_throttled(mocker):
    apply_cid_space_patch()
    dev = tinytuya.Device(GW_ID, "127.0.0.1", KEY, version=3.4)
    dev.set_socketRetryLimit(1)
    dev.set_socketRetryDelay(0)
    connect = _mock_connect(mocker)
    dev._get_socket(False)
    dev._get_socket(False)
    assert connect.call_count == 2


def _silent_gateway(mocker):
    """A connected, patched gateway whose replies never arrive."""
    import socket

    sub = _sub()
    gw = sub.parent
    gw.set_socketPersistent(True)
    gw.set_socketRetryLimit(1)
    sock = mocker.MagicMock()
    sock.recv.side_effect = socket.timeout("timed out")
    gw.socket = sock
    return gw, sub, sock


def test_unanswered_request_keeps_shared_connection(mocker):
    gw, sub, sock = _silent_gateway(mocker)

    assert sub.status() is None
    assert gw.socket is sock
    sock.close.assert_not_called()
    assert gw._tuya_local_unanswered == 1


def test_repeated_unanswered_requests_reopen_connection(mocker):
    from custom_components.tuya_local.helpers.tinytuya_patch import (
        MAX_UNANSWERED_REQUESTS,
    )

    gw, sub, sock = _silent_gateway(mocker)
    mocker.patch("tinytuya.core.XenonDevice.socket.socket")
    for _ in range(MAX_UNANSWERED_REQUESTS):
        sub.status()
    sock.close.assert_not_called()

    sub.status()
    sock.close.assert_called()
    assert gw._tuya_local_unanswered == 0


def test_receive_only_timeout_unchanged(mocker):
    gw, sub, sock = _silent_gateway(mocker)

    assert gw.receive() is None
    assert gw.socket is sock
    assert getattr(gw, "_tuya_local_unanswered", 0) == 0


def test_unanswered_request_waits_only_once(mocker):
    gw, sub, sock = _silent_gateway(mocker)

    sub.status()
    assert sock.recv.call_count == 1


def test_gateway_link_ok_follows_received_messages(mocker):
    from custom_components.tuya_local.helpers import tinytuya_patch

    gw, sub, sock = _silent_gateway(mocker)
    clock = mocker.patch.object(tinytuya_patch.time, "monotonic", return_value=50.0)
    assert not tinytuya_patch.gateway_link_ok(gw)

    gw._tuya_local_last_rx = 50.0  # as set when a message is received
    assert tinytuya_patch.gateway_link_ok(gw)

    clock.return_value = 50.0 + tinytuya_patch.LINK_ALIVE_SECONDS + 1
    assert not tinytuya_patch.gateway_link_ok(gw)

    gw._tuya_local_last_rx = clock.return_value
    gw.socket = None
    assert not tinytuya_patch.gateway_link_ok(gw)


def test_successful_connect_marks_link_alive(mocker):
    from custom_components.tuya_local.helpers import tinytuya_patch

    sub = _sub()
    gw = sub.parent
    gw.set_socketRetryDelay(0)
    mocker.patch("tinytuya.core.XenonDevice.socket.socket")
    mocker.patch.object(gw, "_negotiate_session_key", return_value=True)
    assert gw._get_socket(False) is True
    assert tinytuya_patch.gateway_link_ok(gw)
