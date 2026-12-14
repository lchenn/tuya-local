"""
API for Tuya Local devices.
"""

import asyncio
import logging
import threading
from asyncio.exceptions import CancelledError
from time import time

import tinytuya
from homeassistant.const import (
    CONF_HOST,
    CONF_NAME,
    EVENT_HOMEASSISTANT_STOP,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.start import async_at_started

from .const import (
    API_PROTOCOL_VERSIONS,
    CONF_DEVICE_CID,
    CONF_DEVICE_ID,
    CONF_LOCAL_KEY,
    CONF_MANUFACTURER,
    CONF_MODEL,
    CONF_POLL_ONLY,
    CONF_PROTOCOL_VERSION,
    DOMAIN,
)
from .helpers.config import get_device_id
from .helpers.device_config import possible_matches
from .helpers.log import log_json
from .helpers.tinytuya_patch import gateway_link_ok, pop_child_message

_LOGGER = logging.getLogger(__name__)

# Extra context for tinytuya error codes whose message does not fully describe
# the possible causes.  Error 914 in particular is reported for any failure to
# negotiate a session, which includes a device that is refusing connections
# until it is power cycled, not just a misconfigured key or protocol version.
_ERROR_HINTS = {
    "914": "  If previously running OK, likely the device needs to be power cycled.",
}


def _collect_possible_matches(cached_state, product_ids):
    """Collect possible matches from generator into an array."""
    return list(possible_matches(cached_state, product_ids))


class TuyaLocalDevice(object):
    _SUBDEVICE_POLLING_INTERVAL = 300

    def __init__(
        self,
        name,
        dev_id,
        address,
        local_key,
        protocol_version,
        dev_cid,
        hass: HomeAssistant,
        poll_only=False,
        manufacturer=None,
        model=None,
    ):
        """
        Represents a Tuya-based device.

        Args:
            name (str): The device name.
            dev_id (str): The device id.
            address (str): The network address.
            local_key (str): The encryption key.
            protocol_version (str | number): The protocol version.
            dev_cid (str): The sub device id.
            hass (HomeAssistant): The Home Assistant instance.
            poll_only (bool): True if the device should be polled only.
            manufacturer (str | None): The device manufacturer, if known.
            model (str | None): The device model, if known.
        """
        self._name = name
        self._manufacturer = manufacturer
        self._model = model
        self._children = []
        self._force_dps = []
        self._product_ids = []
        self._running = False
        self._shutdown_listener = None
        self._startup_listener = None
        self._api_protocol_version_index = None
        self._api_protocol_working = False
        self._api_working_protocol_failures = 0
        self.dev_id = dev_id
        self.dev_cid = dev_cid
        try:
            if dev_cid:
                parent, parent_lock = _get_or_create_gateway(
                    hass, dev_id, address, local_key, register=name != "Test"
                )
                self._api = tinytuya.Device(
                    dev_cid,
                    cid=dev_cid,
                    parent=parent,
                )
                self._api_lock = parent_lock
            else:
                if hass.data[DOMAIN].get(dev_id) and name != "Test":
                    self._api = hass.data[DOMAIN][dev_id]["tuyadevice"]
                    self._api_lock = hass.data[DOMAIN][dev_id].get(
                        "tuyadevicelock", asyncio.Lock()
                    )
                else:
                    self._api = tinytuya.Device(dev_id, address, local_key)
                    self._api_lock = asyncio.Lock()
                    if name != "Test":
                        hass.data[DOMAIN][dev_id] = {
                            "tuyadevice": self._api,
                            "tuyadevicelock": self._api_lock,
                        }
        except BaseException as e:
            _LOGGER.error(
                "%s: %s while initialising device %s",
                type(e).__name__,
                e,
                dev_id,
            )
            raise e

        # we handle retries at a higher level so we can rotate protocol version
        self._api.set_socketRetryLimit(1)
        if self._api.parent:
            # Retries cause problems for other children of the parent device
            self._api.parent.set_socketRetryLimit(1)

        self._refresh_task = None
        self._protocol_configured = protocol_version
        self._poll_only = poll_only
        self._temporary_poll = False
        self._last_available = False
        self._cached_state = {}
        self._reset_cached_state()

        self._hass = hass

        # API calls to update Tuya devices are asynchronous and non-blocking.
        # This means you can send a change and immediately request an updated
        # state (like HA does), but because it has not yet finished processing
        # you will be returned the old state.
        # The solution is to keep a temporary list of changed properties that
        # we can overlay onto the state while we wait for the board to update
        # its switches.
        self._FAKE_IT_TIMEOUT = 5
        self._POLLING_INTERVAL = 30
        self._HEARTBEAT_INTERVAL = 5
        if dev_cid:
            # Gateways shared by many sub-devices: poll each one rarely. Their
            # state still updates immediately from command acknowledgements
            # and any reports the gateway pushes.
            self._POLLING_INTERVAL = self._SUBDEVICE_POLLING_INTERVAL
        # More attempts are needed in auto mode so we can cycle through all
        # the possibilities a couple of times
        self._AUTO_CONNECTION_ATTEMPTS = len(API_PROTOCOL_VERSIONS) * 2 + 1
        self._SINGLE_PROTO_CONNECTION_ATTEMPTS = 3
        # The number of failures from a working protocol before retrying other protocols.
        self._AUTO_FAILURE_RESET_COUNT = 10

    @property
    def name(self):
        return self._name

    @property
    def unique_id(self):
        """Return the unique ID for this device."""
        if self.dev_cid:
            return get_device_id(
                {CONF_DEVICE_ID: self.dev_id, CONF_DEVICE_CID: self.dev_cid}
            )
        return self._api.id

    @property
    def device_info(self):
        """Return the device information for this device."""
        info = {
            "identifiers": {(DOMAIN, self.unique_id)},
            "name": self.name,
            "manufacturer": self._manufacturer or "Tuya",
        }
        if self._model:
            info["model"] = self._model
        return info

    @property
    def has_returned_state(self):
        """Return True if the device has returned some state.

        A gateway sub-device keeps its last known state across outages and
        is available while the shared gateway connection is alive, as in
        LocalTuya. Otherwise every sub-device stays unavailable after an
        outage until its own status query is answered, which on a busy or
        weak gateway can take many minutes for dozens of sub-devices.
        """
        gateway = self._gateway()
        if gateway is not None:
            return self.has_fetched_state and gateway_link_ok(gateway)
        return self.has_fetched_state

    @property
    def has_fetched_state(self):
        """Return True if the device has answered a status query.

        Unlike has_returned_state this ignores the gateway link, so it suits
        one-off checks such as setup: a sub-device that is not yet running
        does not keep the gateway connection open after its query.
        """
        cached = self._get_cached_state()
        return len(cached) > 1 or cached.get("updated_at", 0) > 0

    @callback
    def actually_start(self, event=None):
        _LOGGER.debug("Starting monitor loop for %s", self.name)
        self._running = True
        self._shutdown_listener = self._hass.bus.async_listen_once(
            EVENT_HOMEASSISTANT_STOP, self.async_stop
        )
        if not self._refresh_task:
            self._refresh_task = self._hass.async_create_task(self.receive_loop())

    def start(self):
        if self._hass.is_stopping:
            return
        else:
            self._startup_listener = async_at_started(self._hass, self.actually_start)

    async def async_stop(self, event=None):
        _LOGGER.debug("Stopping monitor loop for %s", self.name)
        self._running = False
        self._children.clear()
        self._force_dps.clear()
        if self._refresh_task:
            # Prevent any internal tinytuya retries
            self._api.set_socketRetryLimit(0)
            self._api.set_socketPersistent(False)
            if self._api.parent and not self.dev_cid:
                self._api.parent.set_socketRetryLimit(0)
                self._api.parent.set_socketPersistent(False)
            await self._refresh_task
        _LOGGER.debug("Monitor loop for %s stopped", self.name)
        self._refresh_task = None
        if self._startup_listener:
            self._startup_listener()
            self._startup_listener = None

    def register_entity(self, entity):
        # If this is the first child entity to register, and HA is still
        # starting, refresh the device state so it shows as available without
        # waiting for startup to complete.
        should_poll = len(self._children) == 0 and not self._hass.is_running

        self._children.append(entity)
        for dp in entity._config.dps():
            if dp.force and dp.id not in self._force_dps:
                self._force_dps.append(int(dp.id))

        if not self._running and not self._startup_listener:
            self.start()
        if self.has_returned_state:
            entity.async_schedule_update_ha_state()
        elif should_poll:
            entity.async_schedule_update_ha_state(True)

    async def async_unregister_entity(self, entity):
        self._children.remove(entity)
        if not self._children:
            try:
                await self.async_stop()
            except CancelledError:
                pass

    async def receive_loop(self):
        """Coroutine wrapper for async_receive generator."""
        try:
            async for poll in self.async_receive():
                if isinstance(poll, dict):
                    _LOGGER.debug(
                        "%s received %s",
                        self.name,
                        log_json(poll),
                    )
                    full_poll = poll.pop("full_poll", False)
                    self._cached_state = self._cached_state | poll
                    self._cached_state["updated_at"] = time()
                    self._remove_properties_from_pending_updates(poll)

                    for entity in self._children:
                        # let entities trigger off poll contents directly
                        try:
                            entity.on_receive(poll, full_poll)
                        except BaseException as e:
                            # Don't let exceptions thrown by the entities interrupt the communication loop
                            # Just log them and move on.
                            _LOGGER.exception(
                                "%s on_receive error for entity %s: %s",
                                self.name,
                                entity.entity_id,
                                e,
                            )

                        # clear non-persistant dps that were not in a full poll
                        if full_poll:
                            for dp in entity._config.dps():
                                if not dp.persist and dp.id not in poll:
                                    self._cached_state.pop(dp.id, None)
                        entity.schedule_update_ha_state()
                else:
                    _LOGGER.debug(
                        "%s received non data %s",
                        self.name,
                        log_json(poll),
                    )
            _LOGGER.warning("%s receive loop has terminated", self.name)

        except BaseException as t:
            _LOGGER.exception(
                "%s receive loop terminated by exception %s", self.name, t
            )
        finally:
            # Ensure the persistent connection is closed when the loop exits
            # and device appears as unavailable
            self._set_socket_persistent(False)
            self._reset_cached_state()

    @property
    def should_poll(self):
        # A gateway sub-device that has answered before keeps using the shared
        # persistent connection while the gateway link is down, so that it is
        # back as soon as the gateway reconnects instead of falling back to
        # infrequent polling.
        return self._poll_only or self._temporary_poll or not self.has_fetched_state

    def pause(self):
        self._temporary_poll = True
        _LOGGER.debug("%s pausing connection temporarily", self.name, False)
        self._set_socket_persistent(False)

    def resume(self):
        self._temporary_poll = False

    async def async_receive(self):
        """Receive messages from a persistent connection asynchronously."""
        # If we didn't yet get any state from the device, we may need to
        # negotiate the protocol before making the connection persistent
        persist = not self.should_poll
        # flag to alternate updatedps and status calls to ensure we get
        # all dps updated
        dps_updated = False

        self._set_socket_persistent(persist)

        last_heartbeat = self._cached_state.get("updated_at", 0)
        wifi_api = self._api.parent or self._api

        def follower_of_gateway():
            return self._gateway() is not None and not self._claim_gateway_reader()

        while self._running:
            error_count = self._api_working_protocol_failures
            force_backoff = False
            try:
                last_cache = self._cached_state.get("updated_at", 0)
                now = time()
                full_poll = False
                if (persist == self.should_poll) or (
                    persist and (wifi_api.socket is None)
                ):
                    # use persistent connections after initial communication
                    # has been established.  Until then, we need to rotate
                    # the protocol version, which seems to require a fresh
                    # connection.
                    persist = not self.should_poll
                    _LOGGER.debug(
                        "%s persistant connection set to %s", self.name, persist
                    )
                    self._set_socket_persistent(persist)
                    self._last_full_poll = 0  # ensure we start with a full poll

                needs_full_poll = now - self._last_full_poll > self._POLLING_INTERVAL
                if now - last_cache > self._POLLING_INTERVAL or (
                    persist and needs_full_poll
                ):
                    if (
                        self._force_dps
                        and not dps_updated
                        and self._api_protocol_working
                    ):
                        poll = await self._retry_on_failed_connection(
                            lambda: self._api.updatedps(self._force_dps),
                            f"Failed to update device dps for {self.name}",
                        )
                        dps_updated = True
                    else:
                        poll = await self._retry_on_failed_connection(
                            lambda: self._api.status(),
                            f"Failed to fetch device status for {self.name}",
                        )
                        dps_updated = False
                        full_poll = True
                    self._last_full_poll = now
                    last_heartbeat = now  # reset heartbeat timer on full poll
                elif persist and follower_of_gateway():
                    # Another sub-device reads the shared gateway socket and
                    # heartbeats it; just collect messages queued for us.
                    poll = pop_child_message(self._gateway(), self._api)
                elif persist:
                    if now - last_heartbeat > self._HEARTBEAT_INTERVAL:
                        await self._hass.async_add_executor_job(
                            self._api.heartbeat,
                            True,
                        )
                        last_heartbeat = now
                    poll = await self._hass.async_add_executor_job(
                        self._api.receive,
                    )
                    # Ignore Payload error 904, as 3.4 protocol devices seem to return
                    # this when there is no new data, instead of just returning nothing.
                    if poll and "Err" in poll and poll["Err"] == "904":
                        poll = None
                else:
                    force_backoff = True
                    poll = None

                # Skip processing any response if the device has been stopped while waiting for the response.
                if poll and self._running:
                    if "Err" in poll:
                        # Limit disconnects to the errors that are caused low level
                        # communication problems
                        if poll["Err"] in {"901", "902", "905", "906", "914"}:
                            force_backoff = True
                            persist = False
                            self._set_socket_persistent(False)
                        # increment the error count if not done already
                        if error_count == self._api_working_protocol_failures:
                            self._api_working_protocol_failures += 1
                        if self._api_working_protocol_failures == 1:
                            _LOGGER.warning(
                                "%s error reading: %s", self.name, poll["Error"]
                            )
                        else:
                            _LOGGER.debug(
                                "%s error reading: %s", self.name, poll["Error"]
                            )
                        if "Payload" in poll and poll["Payload"]:
                            _LOGGER.debug(
                                "%s err payload: %s",
                                self.name,
                                poll["Payload"],
                            )
                    else:
                        if "dps" in poll:
                            poll = poll["dps"]
                        if isinstance(poll, dict):
                            poll["full_poll"] = full_poll
                            yield poll

            except CancelledError:
                self._running = False
                # Close the persistent connection when exiting the loop
                persist = False
                _LOGGER.debug("%s receive loop interrupted", self.name)
                self._set_socket_persistent(False)
                raise
            except BaseException as t:
                _LOGGER.exception(
                    "%s receive loop error %s:%s",
                    self.name,
                    type(t).__name__,
                    t,
                )
                persist = False
                self._set_socket_persistent(False)
                force_backoff = True

            available = self.has_returned_state
            if available != self._last_available:
                # Availability of gateway sub-devices also changes with the
                # gateway connection, without a message for this device.
                self._last_available = available
                for entity in self._children:
                    entity.async_schedule_update_ha_state()
            if not available or wifi_api.socket is None:
                force_backoff = True
            if self._running:
                if force_backoff:
                    await asyncio.sleep(5)
                elif self._gateway() is not None and not self._is_gateway_reader():
                    await asyncio.sleep(0.5)
                else:
                    await asyncio.sleep(0.1)

        self._release_gateway_reader()
        # Close the persistent connection when exiting the loop
        self._set_socket_persistent(False)

    def _set_socket_persistent(self, persist):
        """Set connection persistence without closing a shared gateway.

        Closing a gateway's socket because one sub-device saw an error breaks
        the in-flight requests of every other sub-device, which then close and
        reopen it in turn. Gateways that accept only one local connection
        cannot cope with that reconnect storm, so the shared connection stays
        open; tinytuya reconnects it itself when it is actually broken, and it
        is closed once no sub-device uses it.
        """
        self._api.set_socketPersistent(persist)
        if self._gateway() is not None:
            self._api.parent.set_socketPersistent(True)
        elif self._api.parent:
            self._api.parent.set_socketPersistent(persist)

    def _gateway(self):
        """Return the shared gateway object if this is a sub-device."""
        return self._api.parent if self.dev_cid else None

    def _is_gateway_reader(self):
        parent = self._gateway()
        return parent is not None and getattr(parent, _READER_ATTR, None) is self

    def _claim_gateway_reader(self):
        """Make this sub-device the gateway's socket reader if none is active.

        Only called from the event loop, so no locking is needed.
        """
        parent = self._gateway()
        reader = getattr(parent, _READER_ATTR, None)
        if reader is self:
            return True
        if reader is None or not getattr(reader, "_running", False):
            setattr(parent, _READER_ATTR, self)
            return True
        return False

    def _release_gateway_reader(self):
        if self._is_gateway_reader():
            setattr(self._gateway(), _READER_ATTR, None)

    def set_detected_product_id(self, product_id):
        self._product_ids.append(product_id)

    async def async_possible_types(self):
        cached_state = self._get_cached_state()
        if len(cached_state) <= 1:
            # in case of device22 devices, we need to poll them with a dp
            # that exists on the device to get anything back.  Most switch-like
            # devices have dp 1. Lights generally start from 20.  101 is where
            # vendor specific dps start.  Between them, these three should cover
            # most devices.  148 covers a doorbell device that didn't have these
            # 201 covers remote controllers and 2 and 9 cover others without 1
            self._api.set_dpsUsed(
                {
                    "1": None,
                    "2": None,
                    "9": None,
                    "20": None,
                    "60": None,
                    "101": None,
                    "148": None,
                    "201": None,
                }
            )
            await self.async_refresh()
            cached_state = self._get_cached_state()

        return await self._hass.async_add_executor_job(
            _collect_possible_matches,
            cached_state,
            self._product_ids,
        )

    async def async_inferred_type(self):
        best_match = None
        best_quality = 0
        cached_state = self._get_cached_state()
        possible = await self.async_possible_types()
        for config in possible:
            quality = config.match_quality(cached_state, self._product_ids)
            _LOGGER.info(
                "%s considering %s with quality %s",
                self.name,
                config.name,
                quality,
            )
            if quality > best_quality:
                best_quality = quality
                best_match = config

        if best_match:
            return best_match.config_type

        _LOGGER.warning(
            "Detection for %s with dps %s failed",
            self.name,
            log_json(cached_state),
        )

    async def async_refresh(self):
        _LOGGER.debug("Refreshing device state for %s", self.name)
        if not self._running:
            await self._retry_on_failed_connection(
                lambda: self._refresh_cached_state(),
                f"Failed to refresh device state for {self.name}.",
            )

    def get_property(self, dps_id):
        cached_state = self._get_cached_state()
        return cached_state.get(dps_id)

    async def async_set_property(self, dps_id, value):
        await self.async_set_properties({dps_id: value})

    def anticipate_property_value(self, dps_id, value):
        """
        Update a value in the cached state only. This is good for when you
        know the device will reflect a new state in the next update, but
        don't want to wait for that update for the device to represent
        this state.

        The anticipated value will be cleared with the next update.
        """
        self._cached_state[dps_id] = value

    def _reset_cached_state(self):
        if self._gateway() is not None:
            # Keep the last known state; availability follows the gateway.
            self._cached_state = {**self._cached_state, "updated_at": 0}
        else:
            self._cached_state = {"updated_at": 0}
        self._pending_updates = {}
        self._last_connection = 0
        self._last_full_poll = 0

    def _refresh_cached_state(self):
        new_state = self._api.status()
        if new_state:
            if "Err" not in new_state:
                self._cached_state = self._cached_state | new_state.get("dps", {})
                self._cached_state["updated_at"] = time()
                for entity in self._children:
                    for dp in entity._config.dps():
                        # Clear non-persistant dps that were not in the poll
                        if not dp.persist and dp.id not in new_state.get("dps", {}):
                            self._cached_state.pop(dp.id, None)
                    entity.schedule_update_ha_state()
            elif self._api_working_protocol_failures == 1:
                _LOGGER.warning(
                    "%s protocol error %s: %s",
                    self.name,
                    new_state.get("Err"),
                    new_state.get("Error", "message not provided"),
                )
            else:
                _LOGGER.debug(
                    "%s protocol error %s: %s",
                    self.name,
                    new_state.get("Err"),
                    new_state.get("Error", "message not provided"),
                )
        _LOGGER.debug(
            "%s refreshed device state: %s",
            self.name,
            log_json(new_state),
        )
        _LOGGER.debug(
            "new state (incl pending): %s",
            log_json(self._get_cached_state()),
        )
        return new_state

    async def async_set_properties(self, properties):
        if len(properties) == 0:
            return

        self._add_properties_to_pending_updates(properties)
        await self._debounce_sending_updates()

    def _add_properties_to_pending_updates(self, properties):
        now = time()

        pending_updates = self._get_pending_updates()
        for key, value in properties.items():
            pending_updates[key] = {
                "value": value,
                "updated_at": now,
                "sent": False,
            }

        _LOGGER.debug(
            "%s new pending updates: %s",
            self.name,
            log_json(pending_updates),
        )

    def _remove_properties_from_pending_updates(self, data):
        self._pending_updates = {
            key: value
            for key, value in self._pending_updates.items()
            if key not in data or not value["sent"] or data[key] != value["value"]
        }

    async def _debounce_sending_updates(self):
        now = time()
        since = now - self._last_connection
        # set this now to avoid a race condition, it will be updated later
        # when the data is actally sent
        self._last_connection = now
        # Only delay a second if there was recently another command.
        # Otherwise delay 1ms, to keep things simple by reusing the
        # same send mechanism.
        waittime = 1 if since < 1.1 and self.should_poll else 0.001

        await asyncio.sleep(waittime)
        await self._send_pending_updates()

    async def _send_pending_updates(self):
        pending_properties = self._get_unsent_properties()

        _LOGGER.debug(
            "%s sending dps update: %s",
            self.name,
            log_json(pending_properties),
        )

        await self._retry_on_failed_connection(
            lambda: self._set_values(pending_properties),
            "Failed to update device state.",
        )

    def _set_values(self, properties):
        self._api.set_multiple_values(properties, nowait=True)
        now = time()
        self._last_connection = now
        pending_updates = self._get_pending_updates()
        for key in properties.keys():
            pending_updates[key]["updated_at"] = now
            pending_updates[key]["sent"] = True

    async def _retry_on_failed_connection(self, func, error_message):
        if self._api_protocol_version_index is None:
            await self._rotate_api_protocol_version()
        auto = (self._protocol_configured == "auto") and (
            not self._api_protocol_working
        )
        dev22 = self._protocol_configured in (3.22, 3.42, 3.52)
        connections = (
            self._AUTO_CONNECTION_ATTEMPTS
            if auto
            else (
                self._SINGLE_PROTO_CONNECTION_ATTEMPTS * 2
                if dev22
                else self._SINGLE_PROTO_CONNECTION_ATTEMPTS
            )
        )

        last_err_code = None
        last_err_msg = None
        for i in range(connections):
            try:
                if not self._hass.is_stopping:
                    async with self._api_lock:
                        retval = await self._hass.async_add_executor_job(func)
                    if isinstance(retval, dict) and "Error" in retval:
                        last_err_code = retval.get("Err")
                        last_err_msg = retval.get("Error")
                        if last_err_code == "900":
                            # Some devices (e.g. IR/RF remotes) never return
                            # status data; error 900 is their normal response
                            # to a status query. Treat as reachable with no
                            # data so commands can still be sent.
                            self._cached_state["updated_at"] = time()
                            retval = None
                        else:
                            raise AttributeError(retval["Error"])
                    self._api_protocol_working = True
                    self._api_working_protocol_failures = 0
                    return retval
            except BaseException as e:
                _LOGGER.debug(
                    "Retrying after exception %s %s (%d/%d)",
                    type(e).__name__,
                    e,
                    i,
                    connections,
                )
                # Ensure we have a fresh connection for the next attempt
                self._set_socket_persistent(False)

                if i + 1 == connections:
                    self._reset_cached_state()
                    self._api_working_protocol_failures += 1
                    if (
                        self._api_working_protocol_failures
                        > self._AUTO_FAILURE_RESET_COUNT
                    ):
                        self._api_protocol_working = False
                        for entity in self._children:
                            entity.async_schedule_update_ha_state()
                    if last_err_code:
                        log_format = "%s Device reported error %s: %s%s"
                        log_args = (
                            error_message,
                            last_err_code,
                            last_err_msg,
                            _ERROR_HINTS.get(last_err_code, ""),
                        )
                    else:
                        log_format = "%s"
                        log_args = (error_message,)

                    if self._api_working_protocol_failures == 1 and not (
                        last_err_code == "914" and self._protocol_configured == "auto"
                    ):
                        _LOGGER.error(log_format, *log_args)
                    else:
                        _LOGGER.debug(log_format, *log_args)

                if not self._api_protocol_working:
                    await self._rotate_api_protocol_version()

    def _get_cached_state(self):
        cached_state = self._cached_state.copy()
        return {**cached_state, **self._get_pending_properties()}

    def _get_pending_properties(self):
        return {key: prop["value"] for key, prop in self._get_pending_updates().items()}

    def _get_unsent_properties(self):
        return {
            key: info["value"]
            for key, info in self._get_pending_updates().items()
            if not info["sent"]
        }

    def _get_pending_updates(self):
        now = time()
        # sort pending updates according to their API identifier
        pending_updates_sorted = sorted(
            self._pending_updates.items(), key=lambda x: int(x[0])
        )
        self._pending_updates = {
            key: value
            for key, value in pending_updates_sorted
            if not value["sent"]
            or now - value.get("updated_at", 0) < self._FAKE_IT_TIMEOUT
        }
        return self._pending_updates

    async def _rotate_api_protocol_version(self):
        if self._api_protocol_version_index is None:
            try:
                self._api_protocol_version_index = API_PROTOCOL_VERSIONS.index(
                    self._protocol_configured
                )
            except ValueError:
                self._api_protocol_version_index = 0

        # only rotate if configured as auto
        elif self._protocol_configured == "auto":
            self._api_protocol_version_index += 1

        if self._api_protocol_version_index >= len(API_PROTOCOL_VERSIONS):
            self._api_protocol_version_index = 0

        new_version = API_PROTOCOL_VERSIONS[self._api_protocol_version_index]
        _LOGGER.debug(
            "Setting protocol version for %s to %s",
            self.name,
            new_version,
        )
        # Only enable tinytuya's "device22" auto-detect when exlpicitly requested
        # as 3.22, 3.42, or 3.52
        # Enabling this on other devices can cause them to stop responding to commands,
        # as once tinytuya decides to switch to it, it never switches back.
        # 3.2 always uses the "device22" protocol variant.
        # 3.22 is a fake version that actually means 3.3 with auto-detect enabled
        # likewise 3.42 and 3.52 actually mean 3.4 and 3.5 with auto-detect enabled.
        #
        # Note: "device22" is a misnomer for historical reasons. Not all devices with
        # 22 character device ids use this protocol variant.
        if new_version == 3.22:
            new_version = 3.3
            self._api.disabledetect = False
        elif new_version == 3.42:
            new_version = 3.4
            self._api.disabledetect = False
        elif new_version == 3.52:
            new_version = 3.5
            self._api.disabledetect = False
        else:
            self._api.disabledetect = True

        await self._hass.async_add_executor_job(
            self._api.set_version,
            new_version,
        )
        if self._api.parent:
            await self._hass.async_add_executor_job(
                self._api.parent.set_version,
                new_version,
            )

    @staticmethod
    def get_key_for_value(obj, value, fallback=None):
        keys = list(obj.keys())
        values = list(obj.values())
        return keys[values.index(value)] if value in values else fallback


# Sub-devices are created concurrently in executor threads at startup. Without
# this lock each one can miss the others' gateway registration and open its
# own connection, flooding gateways that accept only one local connection.
_GATEWAY_LOCK = threading.Lock()
_READER_ATTR = "_tuya_local_reader"


def _get_or_create_gateway(hass, dev_id, address, local_key, register=True):
    """Return the shared (gateway device, lock) for dev_id, creating if needed.

    Existing gateway connections are reused, including for config flow tests,
    since many gateways accept only one local connection. A gateway created for
    a test (register=False) is not registered for others to share.
    """
    with _GATEWAY_LOCK:
        domain_data = hass.data.setdefault(DOMAIN, {})
        entry = domain_data.get(dev_id)
        if isinstance(entry, dict) and entry.get("tuyadevice") is not None:
            if entry.get("tuyadevicelock") is None:
                entry["tuyadevicelock"] = asyncio.Lock()
            return entry["tuyadevice"], entry["tuyadevicelock"]

        parent = tinytuya.Device(dev_id, address, local_key)
        parent_lock = asyncio.Lock()
        if register:
            if isinstance(entry, dict):
                entry["tuyadevice"] = parent
                entry["tuyadevicelock"] = parent_lock
            else:
                domain_data[dev_id] = {
                    "tuyadevice": parent,
                    "tuyadevicelock": parent_lock,
                }
        return parent, parent_lock


def _gateway_in_use(domain_data, parent):
    """Return True if any registered sub-device still uses this gateway."""
    for entry in domain_data.values():
        if not isinstance(entry, dict):
            continue
        api = entry.get("tuyadevice")
        if api is not None and getattr(api, "parent", None) is parent:
            return True
    return False


async def _async_release_gateway_if_unused(hass, parent):
    """Close and unregister a gateway connection once no sub-device uses it."""
    with _GATEWAY_LOCK:
        domain_data = hass.data.get(DOMAIN, {})
        if _gateway_in_use(domain_data, parent):
            return
        for key, entry in list(domain_data.items()):
            if isinstance(entry, dict) and entry.get("tuyadevice") is parent:
                entry.pop("tuyadevice", None)
                entry.pop("tuyadevicelock", None)
                if not entry:
                    domain_data.pop(key, None)
    try:
        await hass.async_add_executor_job(parent.close)
    except Exception as e:  # noqa: BLE001 - best effort socket cleanup
        _LOGGER.debug("Error closing unused gateway connection: %s", e)


def setup_device(hass: HomeAssistant, config: dict):
    """Setup a tuya device based on passed in config."""

    _LOGGER.info("Creating device: %s", get_device_id(config))
    hass.data[DOMAIN] = hass.data.get(DOMAIN, {})
    device = TuyaLocalDevice(
        config[CONF_NAME],
        config[CONF_DEVICE_ID],
        config[CONF_HOST],
        config[CONF_LOCAL_KEY],
        config[CONF_PROTOCOL_VERSION],
        config.get(CONF_DEVICE_CID),
        hass,
        config[CONF_POLL_ONLY],
        manufacturer=config.get(CONF_MANUFACTURER),
        model=config.get(CONF_MODEL),
    )
    hass.data[DOMAIN][get_device_id(config)] = {
        "device": device,
        "tuyadevice": device._api,
        "tuyadevicelock": device._api_lock,
    }

    return device


async def async_delete_device(hass: HomeAssistant, config: dict):
    device_id = get_device_id(config)
    _LOGGER.info("Deleting device: %s", device_id)
    domain_data = hass.data.get(DOMAIN, {})
    device_entry = domain_data.get(device_id)
    if device_entry is None:
        return

    device = device_entry.get("device")
    api = device_entry.get("tuyadevice")
    parent = getattr(api, "parent", None) if api is not None else None
    if device is not None:
        await device.async_stop()
        device_entry.pop("device", None)
    device_entry.pop("tuyadevice", None)
    device_entry.pop("tuyadevicelock", None)
    if parent is not None:
        await _async_release_gateway_if_unused(hass, parent)
    # Platform setup may cache entity instances in this bucket by config_id.
    # Only drop empty buckets here; async_unload_entry removes the whole bucket
    # after forwarded platform unloads complete.
    if not device_entry:
        domain_data.pop(device_id, None)
