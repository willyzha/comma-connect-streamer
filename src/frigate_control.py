import json
import logging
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
