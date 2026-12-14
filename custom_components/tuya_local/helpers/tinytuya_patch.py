"""Workarounds for issues in the tinytuya library.

tinytuya builds the JSON for each command and then strips every space from
it (``payload.replace(" ", "")``) because some devices reject JSON with
whitespace between tokens. That also strips spaces inside string values.

Some gateways, such as RF bridges for curtain motors, identify their
sub-devices with node ids that contain spaces (for example
``"16 35 1F 42"``). When sent the compacted ``"16351F42"`` they reply
``devid not found``, so the sub-devices cannot be controlled locally.

The same gateways answer ``json obj data unvalid`` to a status query of the
form ``{"cid": "..."}`` and only return data when the query also carries
``"ctype": 0`` (as their own control messages do).

This patch rebuilds the payload for sub-devices whose cid contains spaces:
the original cid is restored wherever it appears, and ``"ctype": 0`` is added
to top-level status queries that lack it. Devices whose cid has no spaces
are unaffected.
"""

import functools
import importlib
import json
import logging
import socket
import threading
import time

_LOGGER = logging.getLogger(__name__)
_PATCHED_ATTR = "_tuya_local_cid_spaces_patched"
_IO_LOCK_ATTR = "_tuya_local_io_lock"
_IO_LOCK_GUARD = threading.Lock()
_NEXT_CONNECT_ATTR = "_tuya_local_next_connect"
_CONNECT_FAILURES_ATTR = "_tuya_local_connect_failures"
CONNECT_BACKOFF_MIN = 5
CONNECT_BACKOFF_MAX = 60
# tinytuya's "Network Error: Device Unreachable"
_ERR_OFFLINE = 905
_REQUEST_PENDING_ATTR = "_tuya_local_request_pending"
_RX_STARTED_ATTR = "_tuya_local_rx_started"
_UNANSWERED_ATTR = "_tuya_local_unanswered"
_TIMED_OUT_ATTR = "_tuya_local_timed_out"
_LAST_RX_ATTR = "_tuya_local_last_rx"
# A shared gateway connection counts as alive while the gateway has sent
# something (heartbeat replies arrive every few seconds) within this time.
LINK_ALIVE_SECONDS = 30
# Consecutive unanswered requests, with nothing received in between, before
# a shared gateway connection is treated as dead and reopened.
MAX_UNANSWERED_REQUESTS = 3


def is_shared_gateway(device) -> bool:
    """Return True for a gateway object whose socket sub-devices share."""
    return not getattr(device, "parent", None) and bool(
        getattr(device, "children", None)
    )


def gateway_link_ok(gateway) -> bool:
    """Return True while a shared gateway connection is up and responsive."""
    last_rx = gateway.__dict__.get(_LAST_RX_ATTR)
    return (
        getattr(gateway, "socket", None) is not None
        and isinstance(last_rx, float)
        and time.monotonic() - last_rx < LINK_ALIVE_SECONDS
    )


def connect_backoff(failures: int) -> float:
    """Seconds to wait before reconnecting after consecutive failures.

    The first failure is retried immediately: these gateways often drop the
    first connection attempt after a quiet period while their Wi-Fi wakes.
    """
    if failures <= 1:
        return 0
    return min(CONNECT_BACKOFF_MAX, CONNECT_BACKOFF_MIN * 2 ** (failures - 2))


def gateway_io_lock(gateway) -> threading.RLock:
    """Return the lock serialising socket I/O on a shared gateway connection.

    Every sub-device of a gateway shares one tinytuya parent object and its
    socket. tuya-local runs one receive loop per sub-device in executor
    threads, so without this lock several threads read and write the same
    socket at once, corrupting frames and the 3.4 session.
    """
    lock = gateway.__dict__.get(_IO_LOCK_ATTR)
    if lock is None:
        with _IO_LOCK_GUARD:
            lock = gateway.__dict__.get(_IO_LOCK_ATTR)
            if lock is None:
                lock = threading.RLock()
                setattr(gateway, _IO_LOCK_ATTR, lock)
    return lock


def pop_child_message(gateway, child):
    """Return a message already received for child, without socket I/O.

    Messages for other sub-devices read by whichever thread holds the socket
    are queued by tinytuya. Returns None if none is queued or the gateway is
    busy (never blocks).
    """
    lock = gateway_io_lock(gateway)
    if not lock.acquire(blocking=False):
        return None
    try:
        queue = getattr(gateway, "received_wrong_cid_queue", None) or []
        for item in queue:
            if item[0] is child:
                queue.remove(item)
                return item[1]
        return None
    finally:
        lock.release()


def restore_cid(payload: bytes, cid: str) -> bytes:
    """Return payload with the space-stripped cid restored and ctype added.

    Payloads that are not JSON objects fall back to a plain byte replacement
    of the quoted compact cid.
    """
    compact = cid.replace(" ", "")
    try:
        obj = json.loads(payload)
    except ValueError, UnicodeDecodeError:
        obj = None

    if not isinstance(obj, dict):
        return payload.replace(
            json.dumps(compact).encode("utf-8"), json.dumps(cid).encode("utf-8")
        )

    def fix(container):
        if isinstance(container, dict) and container.get("cid") == compact:
            container["cid"] = cid
            return True
        return False

    top = fix(obj)
    fix(obj.get("data"))
    # A top-level cid without a "data" wrapper is a status/dp query.
    if top and "data" not in obj and "dps" not in obj:
        obj.setdefault("ctype", 0)

    return json.dumps(obj, separators=(",", ":")).encode("utf-8")


def attribute_unvalid_error(result, child):
    """Tag a cid-less "data unvalid" error with the waiting child's cid.

    Only applies to children whose cid contains spaces (the gateways this
    module targets). Returns result, modified in place when tagged.
    """
    cid = getattr(child, "cid", None)
    if (
        cid
        and " " in cid
        and isinstance(result, dict)
        and result.get("Err") == "900"
        and "cid" not in result
        and "data unvalid" in str(result.get("Payload", ""))
    ):
        result["cid"] = cid
    return result


def apply_cid_space_patch() -> None:
    """Patch tinytuya so sub-device cids keep their spaces. Idempotent."""
    module = importlib.import_module("tinytuya.core.XenonDevice")
    cls = module.XenonDevice
    if getattr(cls.generate_payload, _PATCHED_ATTR, False):
        return

    original = cls.generate_payload

    @functools.wraps(original)
    def generate_payload(self, *args, **kwargs):
        msg = original(self, *args, **kwargs)
        cid = getattr(self, "cid", None)
        if cid and " " in cid and msg.payload:
            msg = msg._replace(payload=restore_cid(msg.payload, cid))
        return msg

    setattr(generate_payload, _PATCHED_ATTR, True)
    cls.generate_payload = generate_payload

    # These gateways answer a query for a sub-device they hold no cached data
    # for with a bare "json obj data unvalid" that carries no cid. tinytuya
    # cannot route it to the requesting child, discards it as "wrong CID" and
    # the child sees no reply at all, so it is marked unavailable and cannot
    # even be commanded. Attribute such cid-less "data unvalid" errors to the
    # child that is waiting, so tuya-local's existing handling of error 900
    # (reachable, no data) applies.
    original_process = cls._process_message
    original_decode = cls._decode_payload

    @functools.wraps(original_process)
    def _process_message(
        self, msg, dev_type=None, from_child=None, minresponse=28, decode_response=True
    ):
        self._tuya_local_waiting_child = from_child
        try:
            return original_process(
                self, msg, dev_type, from_child, minresponse, decode_response
            )
        finally:
            self._tuya_local_waiting_child = None

    @functools.wraps(original_decode)
    def _decode_payload(self, payload):
        return attribute_unvalid_error(
            original_decode(self, payload),
            getattr(self, "_tuya_local_waiting_child", None),
        )

    cls._process_message = _process_message
    cls._decode_payload = _decode_payload

    # Serialise socket I/O on gateways shared by several sub-devices.
    original_send_receive = cls._send_receive
    original_send_receive_quick = cls._send_receive_quick

    @functools.wraps(original_send_receive)
    def _send_receive(
        self,
        payload,
        minresponse=28,
        getresponse=True,
        decode_response=True,
        from_child=None,
    ):
        args = (payload, minresponse, getresponse, decode_response)
        if self.parent or not (self.children or from_child):
            return original_send_receive(self, *args, from_child=from_child)
        with gateway_io_lock(self):
            setattr(self, _REQUEST_PENDING_ATTR, payload is not None)
            setattr(self, _TIMED_OUT_ATTR, False)
            try:
                return original_send_receive(self, *args, from_child=from_child)
            finally:
                if getattr(self, _TIMED_OUT_ATTR, False):
                    setattr(
                        self, _UNANSWERED_ATTR, getattr(self, _UNANSWERED_ATTR, 0) + 1
                    )
                setattr(self, _REQUEST_PENDING_ATTR, False)
                setattr(self, _TIMED_OUT_ATTR, False)

    @functools.wraps(original_send_receive_quick)
    def _send_receive_quick(self, payload, recv_retries, from_child=None):
        if self.parent or not (self.children or from_child):
            return original_send_receive_quick(
                self, payload, recv_retries, from_child=from_child
            )
        with gateway_io_lock(self):
            return original_send_receive_quick(
                self, payload, recv_retries, from_child=from_child
            )

    cls._send_receive = _send_receive
    cls._send_receive_quick = _send_receive_quick

    # Throttle reconnects to shared gateways. Every sub-device's request
    # otherwise opens a new connection as soon as the previous one failed,
    # and gateways that accept a single local connection crash under that
    # load. One gateway-wide backoff (like LocalTuya's single connection per
    # gateway) bounds the attempts no matter how many sub-devices there are.
    original_get_socket = cls._get_socket

    @functools.wraps(original_get_socket)
    def _get_socket(self, renew):
        if not is_shared_gateway(self):
            return original_get_socket(self, renew)
        with gateway_io_lock(self):
            connecting = renew or self.socket is None
            if connecting and time.monotonic() < getattr(self, _NEXT_CONNECT_ATTR, 0):
                return _ERR_OFFLINE
            result = original_get_socket(self, renew)
            if not connecting:
                return result
            if result is True:
                setattr(self, _CONNECT_FAILURES_ATTR, 0)
                setattr(self, _NEXT_CONNECT_ATTR, 0)
                setattr(self, _LAST_RX_ATTR, time.monotonic())
            else:
                failures = getattr(self, _CONNECT_FAILURES_ATTR, 0) + 1
                setattr(self, _CONNECT_FAILURES_ATTR, failures)
                setattr(
                    self,
                    _NEXT_CONNECT_ATTR,
                    time.monotonic() + connect_backoff(failures),
                )
                _LOGGER.debug(
                    "Gateway %s connection failed (%d in a row), next attempt in %ss",
                    self.id,
                    failures,
                    connect_backoff(failures),
                )
            return result

    cls._get_socket = _get_socket

    # A request that gets no reply in time makes tinytuya close the socket
    # and reconnect. On a shared gateway that drops every sub-device's
    # connection, and gateways answer some requests late or not at all (for
    # example a query for a sub-device they hold no data for, over a weak
    # Wi-Fi link). Like LocalTuya, let such a request fail on its own and
    # keep the connection, unless several requests in a row go unanswered
    # with nothing received in between, which means the connection is dead.
    # Only timeouts before any byte of a reply arrived are absorbed, so the
    # stream is never left part-way through a message.
    original_receive = cls._receive
    original_recv_all = cls._recv_all

    @functools.wraps(original_recv_all)
    def _recv_all(self, length):
        data = original_recv_all(self, length)
        setattr(self, _RX_STARTED_ATTR, True)
        return data

    @functools.wraps(original_receive)
    def _receive(self):
        if not is_shared_gateway(self):
            return original_receive(self)
        if getattr(self, _REQUEST_PENDING_ATTR, False) and getattr(
            self, _TIMED_OUT_ATTR, False
        ):
            # tinytuya reads again after an empty result; after an absorbed
            # timeout that would hold the shared connection for a second
            # full timeout, so report no reply straight away.
            return None
        setattr(self, _RX_STARTED_ATTR, False)
        try:
            msg = original_receive(self)
        except socket.timeout:
            if not getattr(self, _REQUEST_PENDING_ATTR, False) or getattr(
                self, _RX_STARTED_ATTR, False
            ):
                raise
            unanswered = getattr(self, _UNANSWERED_ATTR, 0)
            if unanswered >= MAX_UNANSWERED_REQUESTS:
                setattr(self, _UNANSWERED_ATTR, 0)
                _LOGGER.debug(
                    "Gateway %s: %d requests in a row unanswered, reconnecting",
                    self.id,
                    unanswered + 1,
                )
                raise
            setattr(self, _TIMED_OUT_ATTR, True)
            _LOGGER.debug(
                "Gateway %s: no reply in time, keeping the connection", self.id
            )
            return None
        setattr(self, _UNANSWERED_ATTR, 0)
        setattr(self, _TIMED_OUT_ATTR, False)
        if msg is not None:
            setattr(self, _LAST_RX_ATTR, time.monotonic())
        return msg

    cls._recv_all = _recv_all
    cls._receive = _receive
    _LOGGER.debug("Patched tinytuya to preserve spaces in sub-device cids")
