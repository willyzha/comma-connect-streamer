from datetime import datetime, timezone
import json
import logging
import os
import subprocess
import tempfile

logger = logging.getLogger('status_card')


def _format_last_fix(raw_time) -> str:
    if raw_time is None:
        return "Waiting for next drive..."
    try:
        ts = float(raw_time)
        if ts > 1e12:
            ts /= 1000.0
        dt = datetime.fromtimestamp(ts, tz=timezone.utc).astimezone()
        return dt.strftime("%Y-%m-%d %I:%M %p %Z")
    except (ValueError, TypeError, OSError):
        return str(raw_time)[:40]


def format_status_text(location_data: dict | None) -> str:
    if not isinstance(location_data, dict) or not location_data:
        return "\n".join([
            "COMMA DASHCAM  |  PARKED",
            "No recent telemetry available",
            "Waiting for next drive...",
        ])

    raw_state = str(location_data.get('device_state') or 'parked').strip().lower()
    state_labels = {
        'driving': 'DRIVING',
        'standby': 'STANDBY',
        'powered_off': 'DEEP SLEEP',
        'offline': 'OFFLINE',
    }
    state_label = state_labels.get(raw_state, raw_state.replace('_', ' ').upper())

    lines = [f"COMMA DASHCAM  |  {state_label}"]

    battery = location_data.get('battery_voltage')
    if battery is not None:
        try:
            lines.append(f"12V Battery: {float(battery):.2f} V")
        except (ValueError, TypeError):
            lines.append(f"12V Battery: {battery}")

    address = str(location_data.get('address') or '').strip()
    lat = location_data.get('lat')
    lng = location_data.get('lng')
    if address:
        loc_str = address if len(address) <= 68 else address[:65].rstrip() + "..."
        lines.append(f"Location: {loc_str}")
    elif lat is not None and lng is not None:
        try:
            lines.append(f"Location: {float(lat):.5f}, {float(lng):.5f}")
        except (ValueError, TypeError):
            lines.append(f"Location: {lat}, {lng}")

    lines.append(f"Last Fix: {_format_last_fix(location_data.get('time'))}")
    return "\n".join(lines)


class StatusCardRenderer:
    """Renders and RAM-caches a compact 2-second parked status card MPEG-TS clip."""

    def __init__(
        self,
        width: int = 1052,
        height: int = 660,
        location_cache_path: str | None = None,
        fallback_clip_path: str | None = None,
        ffmpeg_path: str = '/usr/bin/ffmpeg',
        font_path: str = '/usr/share/fonts/roboto/Roboto-Thin.ttf',
        cache_dir: str = '/dev/shm/dashcam',
        dynamic_enabled: bool = True,
        duration_s: int = 2,
        subprocess_call=None,
    ):
        self.width = int(width)
        self.height = int(height)
        self.location_cache_path = location_cache_path
        self.fallback_clip_path = fallback_clip_path
        self.ffmpeg_path = ffmpeg_path
        self.font_path = font_path
        self.cache_dir = cache_dir if os.path.isdir(os.path.dirname(cache_dir.rstrip('/')) or '/') else tempfile.gettempdir()
        self.dynamic_enabled = bool(dynamic_enabled)
        self.duration_s = max(1, int(duration_s))
        self._subprocess_call = subprocess_call or subprocess.call

        self._cached_key = None
        self._cached_bytes: bytes | None = None
        self._fallback_bytes: bytes | None = None

    def _load_fallback_bytes(self) -> bytes:
        if self._fallback_bytes is not None:
            return self._fallback_bytes
        if self.fallback_clip_path and os.path.isfile(self.fallback_clip_path):
            try:
                with open(self.fallback_clip_path, 'rb') as f:
                    self._fallback_bytes = f.read()
                    return self._fallback_bytes
            except OSError as e:
                logger.warning("Failed to read fallback clip %s: %s", self.fallback_clip_path, e)
        return b""

    def _load_location_data(self) -> dict | None:
        if not self.location_cache_path or not os.path.isfile(self.location_cache_path):
            return None
        try:
            with open(self.location_cache_path, 'r', encoding='utf-8') as f:
                data = json.load(f)
            return data if isinstance(data, dict) else None
        except Exception:
            return None

    def get_bytes(self) -> bytes:
        if not self.dynamic_enabled:
            return self._load_fallback_bytes()

        text_payload = format_status_text(self._load_location_data())
        cache_key = (self.width, self.height, text_payload)
        if cache_key == self._cached_key and self._cached_bytes is not None:
            return self._cached_bytes

        try:
            os.makedirs(self.cache_dir, exist_ok=True)
            txt_path = os.path.join(self.cache_dir, 'status_card.txt')
            ts_path = os.path.join(self.cache_dir, 'status_card.ts')
            tmp_ts_path = ts_path + '.tmp'

            with open(txt_path, 'w', encoding='utf-8') as f:
                f.write(text_payload)

            font_size = max(16, int(self.height * 0.045))
            line_spacing = max(8, int(font_size * 0.55))
            vf_filter = (
                f"drawtext=fontfile={self.font_path}:textfile={txt_path}:"
                f"fontcolor=#E5E7EB:fontsize={font_size}:line_spacing={line_spacing}:"
                f"x=(w-text_w)/2:y=(h-text_h)/2:"
                f"box=1:boxcolor=#1F2937@0.85:boxborderw=28"
            )
            cmd = [
                self.ffmpeg_path,
                '-loglevel', 'error',
                '-nostats',
                '-y',
                '-f', 'lavfi',
                '-i', f'color=c=#111827:s={self.width}x{self.height}:r=20:d={self.duration_s}',
                '-vf', vf_filter,
                '-c:v', 'libx264',
                '-preset', 'veryfast',
                '-crf', '24',
                '-bf', '0',
                '-pix_fmt', 'yuv420p',
                '-profile:v', 'high',
                '-r', '20',
                '-g', '20',
                '-x264-params', 'repeat-headers=1:scenecut=0',
                '-an',
                '-f', 'mpegts',
                tmp_ts_path,
            ]
            ret = self._subprocess_call(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
            if ret == 0 and os.path.isfile(tmp_ts_path):
                os.replace(tmp_ts_path, ts_path)
                with open(ts_path, 'rb') as f:
                    rendered = f.read()
                if rendered:
                    self._cached_key = cache_key
                    self._cached_bytes = rendered
                    logger.info(
                        "Rendered parked status card (%dx%d, %d bytes): %s",
                        self.width,
                        self.height,
                        len(rendered),
                        text_payload.splitlines()[0],
                    )
                    return rendered
            logger.warning("ffmpeg status card render failed (rc=%s); using fallback clip.", ret)
        except Exception as e:
            logger.warning("Error rendering parked status card: %s; using fallback clip.", e)

        return self._load_fallback_bytes()
