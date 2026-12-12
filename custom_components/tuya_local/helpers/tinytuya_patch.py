"""Workarounds for issues in the tinytuya library.

tinytuya builds the JSON for each command and then strips every space from
it (``payload.replace(" ", "")``) because some devices reject JSON with
whitespace between tokens. That also strips spaces inside string values.

Some gateways, such as RF bridges for curtain motors, identify their
sub-devices with node ids that contain spaces (for example
``"16 35 1F 42"``). When sent the compacted ``"16351F42"`` they reply
``devid not found``, so the sub-devices cannot be controlled locally.

This patch puts the original sub-device cid back into the generated
payload. Devices whose cid has no spaces are unaffected.
"""

import functools
import importlib
import json
import logging

_LOGGER = logging.getLogger(__name__)
_PATCHED_ATTR = "_tuya_local_cid_spaces_patched"


def restore_cid(payload: bytes, cid: str) -> bytes:
    """Replace the space-stripped cid in payload with the original cid."""
    compact = json.dumps(cid.replace(" ", "")).encode("utf-8")
    original = json.dumps(cid).encode("utf-8")
    return payload.replace(compact, original)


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
