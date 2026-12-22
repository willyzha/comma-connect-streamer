import json
import logging
import threading
import time
from urllib.error import URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

try:
    import paho.mqtt.client as mqtt
except ImportError:
    mqtt = None

logger = logging.getLogger('frigate_control')

VALID_IDLE_MODES = ('frigate_auto_disable', 'frigate_record_pause', 'always_on')


def _make_mqtt_client():
    if mqtt is None:
        return None
    try:
        return mqtt.Client(mqtt.CallbackAPIVersion.VERSION1)
    except AttributeError:
        return mqtt.Client()


class FrigateController:
    """Coordinates Frigate camera state over MQTT and verifies MediaMTX RTSP readers."""

    def __init__(
        self,
        mode: str = 'always_on',
        mqtt_host: str = 'localhost',
        mqtt_port: int = 1883,
        mqtt_user: str | None = None,
        mqtt_password: str | None = None,
        topic_prefix: str = 'frigate',
        camera_name: str = 'comma_dashcam',
        mediamtx_api_url: str = 'http://127.0.0.1:9997',
        mediamtx_path: str = 'comma_dashcam',
        client_factory=None,
        urlopen_fn=None,
    ):
        cleaned_mode = str(mode or 'always_on').strip().lower()
        self.mode = cleaned_mode if cleaned_mode in VALID_IDLE_MODES else 'always_on'
        self.mqtt_host = str(mqtt_host or 'localhost').strip()
        self.mqtt_port = int(mqtt_port or 1883)
        self.mqtt_user = mqtt_user
        self.mqtt_password = mqtt_password
        self.topic_prefix = str(topic_prefix or 'frigate').strip().strip('/')
        self.camera_name = str(camera_name or 'comma_dashcam').strip().strip('/')
        self.mediamtx_api_url = str(mediamtx_api_url or 'http://127.0.0.1:9997').strip().rstrip('/')
        self.mediamtx_path = str(mediamtx_path or 'comma_dashcam').strip().strip('/')
        self._client_factory = client_factory or _make_mqtt_client
        self._urlopen = urlopen_fn or urlopen
        self._watcher_stop = threading.Event()
        self._watcher_thread: threading.Thread | None = None
        self._watcher_client = None
        self._last_availability: str | None = None

    def _topic(self, setting: str) -> str:
        return f"{self.topic_prefix}/{self.camera_name}/{setting}/set"

    def _publish(
        self,
        messages: list[tuple[str, str]],
        max_attempts: int = 3,
        retry_delay: float = 2.0,
        sleep_fn=time.sleep,
    ) -> bool:
        if not messages:
            return True
        client = self._client_factory()
        if client is None:
            logger.warning("paho-mqtt is unavailable; cannot publish Frigate MQTT commands.")
            return False

        attempts = max(1, int(max_attempts))
        delay = max(0.0, float(retry_delay))
        for attempt in range(1, attempts + 1):
            loop_started = False
            try:
                if self.mqtt_user and self.mqtt_password:
                    client.username_pw_set(self.mqtt_user, self.mqtt_password)
                client.connect(self.mqtt_host, self.mqtt_port, 15)
                client.loop_start()
                loop_started = True
                for topic, payload in messages:
                    info = client.publish(topic, payload, qos=1, retain=False)
                    if hasattr(info, 'wait_for_publish'):
                        info.wait_for_publish(timeout=3.0)
                logger.info(
                    "Published Frigate MQTT command(s): %s",
                    ", ".join(f"{t}={p}" for t, p in messages),
                )
                return True
            except Exception as e:
                if attempt < attempts:
                    logger.warning(
                        "Failed to publish Frigate MQTT command(s) to %s:%s (attempt %d/%d): %s. Retrying in %.1fs...",
                        self.mqtt_host,
                        self.mqtt_port,
                        attempt,
                        attempts,
                        e,
                        delay,
                    )
                else:
                    logger.warning(
                        "Failed to publish Frigate MQTT command(s) to %s:%s (attempt %d/%d): %s",
                        self.mqtt_host,
                        self.mqtt_port,
                        attempt,
                        attempts,
                        e,
                    )
            finally:
                if loop_started:
                    try:
                        client.loop_stop()
                    except Exception:
                        pass
                try:
                    client.disconnect()
                except Exception:
                    pass

            if attempt < attempts:
                sleep_fn(delay)
                delay = min(delay * 2.0, 30.0)
        return False

    def activate_for_stream(
        self,
        max_attempts: int = 3,
        retry_delay: float = 2.0,
        sleep_fn=time.sleep,
    ) -> bool:
        if self.mode == 'frigate_auto_disable':
            return self._publish(
                [
                    (self._topic('enabled'), 'ON'),
                    (self._topic('recordings'), 'ON'),
                    (self._topic('detect'), 'ON'),
                ],
                max_attempts=max_attempts,
                retry_delay=retry_delay,
                sleep_fn=sleep_fn,
            )
        if self.mode == 'frigate_record_pause':
            return self._publish(
                [
                    (self._topic('recordings'), 'ON'),
                    (self._topic('detect'), 'ON'),
                ],
                max_attempts=max_attempts,
                retry_delay=retry_delay,
                sleep_fn=sleep_fn,
            )
        return True

    def deactivate_after_stream(
        self,
        max_attempts: int = 3,
        retry_delay: float = 2.0,
        sleep_fn=time.sleep,
    ) -> bool:
        if self.mode == 'frigate_auto_disable':
            return self._publish(
                [
                    (self._topic('enabled'), 'OFF'),
                ],
                max_attempts=max_attempts,
                retry_delay=retry_delay,
                sleep_fn=sleep_fn,
            )
        if self.mode == 'frigate_record_pause':
            return self._publish(
                [
                    (self._topic('recordings'), 'OFF'),
                    (self._topic('detect'), 'OFF'),
                ],
                max_attempts=max_attempts,
                retry_delay=retry_delay,
                sleep_fn=sleep_fn,
            )
        return True

    def is_reader_ready(self) -> bool:
        url = f"{self.mediamtx_api_url}/v3/paths/get/{quote(self.mediamtx_path, safe='')}"
        req = Request(url, method='GET')
        try:
            with self._urlopen(req, timeout=2.0) as resp:
                raw = resp.read().decode('utf-8', errors='replace')
            data = json.loads(raw)
            if not isinstance(data, dict):
                return False
            return bool(data.get('ready')) and len(data.get('readers') or []) > 0
        except (URLError, TimeoutError, ValueError, OSError):
            return False
        except Exception:
            return False

    def wait_for_reader(self, timeout_s: float = 12.0, poll_interval: float = 0.5, sleep_fn=time.sleep) -> bool:
        deadline = time.monotonic() + max(0.0, float(timeout_s))
        while True:
            if self.is_reader_ready():
                return True
            if time.monotonic() >= deadline:
                return False
            sleep_fn(poll_interval)

    def _availability_topic(self) -> str:
        return f"{self.topic_prefix}/available"

    def _enabled_state_topic(self) -> str:
        return f"{self.topic_prefix}/{self.camera_name}/enabled/state"

    def _handle_availability_message(
        self,
        topic: str,
        payload: str,
        retain: bool,
        on_frigate_online,
    ) -> bool:
        expected_topic = self._availability_topic()
        if str(topic or '').strip() != expected_topic:
            return False
        state = str(payload or '').strip().lower()
        prev = self._last_availability
        if state in ('online', 'offline'):
            self._last_availability = state
        if state == 'online' and (not retain or prev == 'offline'):
            logger.info(
                "Detected Frigate birth message (%s=online); requesting idle state resync.",
                expected_topic,
            )
            if on_frigate_online is not None:
                try:
                    on_frigate_online()
                except Exception as e:
                    logger.error("Error in on_frigate_online callback: %s", e)
            return True
        return False

    def _handle_enabled_state_message(
        self,
        topic: str,
        payload: str,
        retain: bool,
        on_camera_enabled_change,
    ) -> bool:
        expected_topic = self._enabled_state_topic()
        if str(topic or '').strip() != expected_topic or retain:
            return False
        state = str(payload or '').strip().upper()
        if state not in ('ON', 'OFF'):
            return False
        enabled = (state == 'ON')
        if on_camera_enabled_change is not None:
            try:
                on_camera_enabled_change(enabled)
            except Exception as e:
                logger.error("Error in on_camera_enabled_change callback: %s", e)
        return True

    def start_availability_watcher(
        self,
        on_frigate_online,
        on_camera_enabled_change=None,
        initial_delay: float = 5.0,
        max_delay: float = 60.0,
    ) -> bool:
        if self.mode == 'always_on' or mqtt is None or on_frigate_online is None:
            return False
        if self._watcher_thread is not None and self._watcher_thread.is_alive():
            return True
        self._watcher_stop.clear()

        def _watch():
            avail_topic = self._availability_topic()
            enabled_topic = self._enabled_state_topic()
            watch_enabled = (
                on_camera_enabled_change is not None
                and self.mode == 'frigate_auto_disable'
            )
            client = self._client_factory()
            if client is None:
                logger.warning("paho-mqtt is unavailable; cannot watch %s.", avail_topic)
                return
            self._watcher_client = client
            if self.mqtt_user and self.mqtt_password:
                client.username_pw_set(self.mqtt_user, self.mqtt_password)
            if hasattr(client, 'reconnect_delay_set'):
                try:
                    client.reconnect_delay_set(
                        min_delay=max(1, int(initial_delay)),
                        max_delay=max(1, int(max_delay)),
                    )
                except Exception:
                    pass

            def _on_connect(c, _userdata, _flags, rc, *_args):
                if rc == 0:
                    topics = [avail_topic]
                    c.subscribe(avail_topic)
                    if watch_enabled:
                        c.subscribe(enabled_topic)
                        topics.append(enabled_topic)
                    logger.info("Subscribed to Frigate MQTT topic(s): %s", ", ".join(topics))
                else:
                    logger.warning("Frigate birth watcher MQTT connect returned rc=%s", rc)

            def _on_message(_c, _userdata, msg):
                try:
                    raw = msg.payload
                    text = raw.decode('utf-8', errors='replace') if isinstance(raw, (bytes, bytearray)) else str(raw or '')
                    topic = str(msg.topic)
                    retain = bool(getattr(msg, 'retain', False))
                    if self._handle_availability_message(topic, text, retain, on_frigate_online):
                        return
                    if watch_enabled:
                        self._handle_enabled_state_message(topic, text, retain, on_camera_enabled_change)
                except Exception as e:
                    logger.debug("Error handling Frigate MQTT message: %s", e)

            client.on_connect = _on_connect
            client.on_message = _on_message

            delay = max(1.0, float(initial_delay))
            cap = max(delay, float(max_delay))
            connected = False
            while not self._watcher_stop.is_set():
                try:
                    client.connect(self.mqtt_host, self.mqtt_port, 60)
                    connected = True
                    break
                except Exception as e:
                    logger.warning(
                        "Frigate birth watcher could not connect to %s:%s: %s. Retrying in %.0fs...",
                        self.mqtt_host,
                        self.mqtt_port,
                        e,
                        delay,
                    )
                    slept = 0.0
                    while slept < delay and not self._watcher_stop.is_set():
                        self._watcher_stop.wait(min(1.0, delay - slept))
                        slept += 1.0
                    delay = min(delay * 2.0, cap)

            if not connected or self._watcher_stop.is_set():
                return

            try:
                client.loop_start()
                while not self._watcher_stop.is_set():
                    self._watcher_stop.wait(1.0)
            finally:
                try:
                    client.loop_stop()
                except Exception:
                    pass
                try:
                    client.disconnect()
                except Exception:
                    pass
                self._watcher_client = None

        self._watcher_thread = threading.Thread(
            target=_watch,
            name="FrigateAvailabilityWatcher",
            daemon=True,
        )
        self._watcher_thread.start()
        return True

    def stop_availability_watcher(self) -> None:
        self._watcher_stop.set()
        client = self._watcher_client
        if client is not None:
            try:
                client.disconnect()
            except Exception:
                pass
            try:
                client.loop_stop()
            except Exception:
                pass
        thread = self._watcher_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=3.0)
        self._watcher_thread = None
        self._watcher_client = None
