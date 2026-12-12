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

_LOGGER = logging.getLogger(__name__)
_PATCHED_ATTR = "_tuya_local_cid_spaces_patched"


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
    _LOGGER.debug("Patched tinytuya to preserve spaces in sub-device cids")
