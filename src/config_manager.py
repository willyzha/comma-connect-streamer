import os
import re
from urllib.parse import urlparse

_SRC_DIR = os.path.dirname(os.path.abspath(__file__))
_ROOT_DIR = os.path.dirname(_SRC_DIR)

CONFIG_CANDIDATES = [
    '/config/config.conf',
    '/config/config.env',
    '/config/.env',
    os.path.join(os.getcwd(), 'config.conf'),
    os.path.join(os.getcwd(), 'config', 'config.conf'),
    os.path.join(_SRC_DIR, 'config.conf'),
    os.path.join(_ROOT_DIR, 'config.conf'),
    os.path.join(os.getcwd(), 'config.env'),
    os.path.join(os.getcwd(), 'config', 'config.env'),
    os.path.join(_SRC_DIR, 'config.env'),
    os.path.join(_ROOT_DIR, 'config.env'),
    os.path.join(os.getcwd(), '.env'),
    os.path.join(_SRC_DIR, '.env'),
    os.path.join(_SRC_DIR, 'config', '.env'),
    os.path.join(_ROOT_DIR, 'config', '.env'),
]

PLACEHOLDERS = {
    'your_dongle_id_here',
    'your_jwt_key_here',
    'JWT your_jwt_key_here',
    'your_password',
    'your_mqtt_password',
    'your_device_id',
}

SECRET_KEYS = {'COMMA_JWT_KEY', 'MQTT_PASSWORD', 'GITHUB_PASS', 'WEB_UI_PASSWORD'}

SECTION_METADATA = [
    {
        'id': 'connection',
        'title': 'Connection & Auth',
        'description': 'Konik or Comma Connect API endpoint, Dongle ID, and JWT auto-refresh settings.',
    },
    {
        'id': 'stream',
        'title': 'Video Stream & Downloader',
        'description': 'Segment polling window, timestamp overlays, and local clip handling.',
    },
    {
        'id': 'mqtt',
        'title': 'Home Assistant MQTT',
        'description': 'Publish GPS tracker, vehicle telemetry, and Home Assistant auto-discovery sensors.',
    },
    {
        'id': 'advanced',
        'title': 'Advanced & Web UI',
        'description': 'Logging, paths, HTTP retries, and optional Web UI credentials.',
    },
]

CONFIG_SCHEMA = [
    # Connection & Auth
    {
        'key': 'COMMA_API_URL',
        'section': 'connection',
        'label': 'API Base URL',
        'type': 'url',
        'default': 'https://api.konik.ai',
        'description': 'Cloud API host (https://api.konik.ai for Konik, https://api.commadotai.com for Comma Connect).',
    },
    {
        'key': 'COMMA_ATHENA_URL',
        'section': 'connection',
        'label': 'Athena RPC URL (Optional)',
        'type': 'optional_url',
        'default': '',
        'description': 'Leave blank to auto-derive (https://api.konik.ai/ws for Konik, https://athena.comma.ai for Comma).',
    },
    {
        'key': 'COMMA_DONGLE_ID',
        'section': 'connection',
        'label': 'Dongle ID',
        'type': 'str',
        'default': '',
        'description': '16-character Dongle ID from Konik or Comma Connect.',
    },
    {
        'key': 'COMMA_JWT_KEY',
        'section': 'connection',
        'label': 'JWT Token',
        'type': 'secret',
        'default': '',
        'description': 'Initial JWT from stable.konik.ai or jwt.comma.ai. Leave blank to keep saved token.',
    },
    {
        'key': 'JWT_AUTO_REFRESH',
        'section': 'connection',
        'label': 'Auto-Refresh Konik JWT',
        'type': 'bool',
        'default': True,
        'description': 'Automatically roll 90-day Konik JWTs via /v2/user/token before expiration.',
    },
    {
        'key': 'JWT_REFRESH_THRESHOLD_DAYS',
        'section': 'connection',
        'label': 'Refresh Threshold (Days)',
        'type': 'int',
        'min': 1,
        'max': 89,
        'default': 30,
        'description': 'Refresh Konik JWT proactively when fewer than this many days remain.',
    },
    {
        'key': 'JWT_CACHE_PATH',
        'section': 'connection',
        'label': 'JWT Cache Path',
        'type': 'str',
        'default': '/config/jwt.cache',
        'description': 'Persistent file path used to store automatically refreshed JWT tokens.',
    },
    # Video Stream & Downloader
    {
        'key': 'DISABLE_COMMA',
        'section': 'stream',
        'label': 'Disable Video Downloader',
        'type': 'bool',
        'default': False,
        'description': 'Disable downloading driving clips while keeping MediaMTX and/or MQTT active.',
    },
    {
        'key': 'WRITE_TIMESTAMPS',
        'section': 'stream',
        'label': 'Burn-In Timestamps',
        'type': 'bool',
        'default': True,
        'description': 'Overlay local timestamps and route segment metadata onto video clips.',
    },
    {
        'key': 'UPSCALE_VIDEO',
        'section': 'stream',
        'label': 'Normalize & Sharpen Video',
        'type': 'bool',
        'default': True,
        'description': 'Dynamically detect input resolution: upscale low-res clips to target width/height with Lanczos, never downscale higher-res clips, skip redundant scaling/denoise on native high-res clips, and apply Contrast Adaptive Sharpening (CAS).',
    },
    {
        'key': 'UPSCALE_WIDTH',
        'section': 'stream',
        'label': 'Target Video Width (px)',
        'type': 'int',
        'default': 1052,
        'min': 526,
        'max': 1928,
        'description': 'Minimum target width when Normalize & Sharpen Video is enabled (e.g. 1052 or 1536). Larger inputs are never downscaled.',
    },
    {
        'key': 'UPSCALE_HEIGHT',
        'section': 'stream',
        'label': 'Target Video Height (px)',
        'type': 'int',
        'default': 660,
        'min': 330,
        'max': 1208,
        'description': 'Minimum target height when Normalize & Sharpen Video is enabled (e.g. 660 or 960). Larger inputs are never downscaled.',
    },
    {
        'key': 'VIDEO_DENOISE_MODE',
        'section': 'stream',
        'label': 'Denoise & Deblock Filter',
        'type': 'select',
        'choices': ['auto', 'off', 'on'],
        'default': 'auto',
        'description': 'Control deblock + hqdn3d temporal denoise: auto (only on low-res clips smaller than 1052x660; off on native high-res for sharper license plates), off (never denoise), or on (always denoise when processing is enabled).',
    },
    {
        'key': 'UPSCALE_SHARPEN_STRENGTH',
        'section': 'stream',
        'label': 'Sharpen Strength (CAS)',
        'type': 'select',
        'choices': ['0.0', '0.3', '0.5', '0.7', '0.9'],
        'default': '0.5',
        'description': 'Contrast Adaptive Sharpening strength when upscaling/processing is enabled (0.0 off, 0.3 subtle, 0.5 balanced, 0.7 strong, 0.9 aggressive).',
    },
    {
        'key': 'DEWARP_FISHEYE',
        'section': 'stream',
        'label': 'De-warp Wide-Angle Fisheye',
        'type': 'bool',
        'default': False,
        'description': 'Rectify Comma 3/3X wide-angle fisheye clips into a flat rectangular image using ffmpeg v360.',
    },
    {
        'key': 'DEWARP_FOV',
        'section': 'stream',
        'label': 'De-warp Horizontal FOV (deg)',
        'type': 'select',
        'choices': ['90', '100', '105', '110'],
        'default': '100',
        'description': 'Rectilinear horizontal field of view when fisheye de-warp is enabled (90 tighter, 100 balanced, 105 wide, 110 ultra-wide).',
    },
    {
        'key': 'IDLE_STREAM_MODE',
        'section': 'stream',
        'label': 'Idle Stream Mode',
        'type': 'select',
        'choices': ['frigate_auto_disable', 'frigate_record_pause', 'always_on'],
        'default': 'always_on',
        'description': 'Control idle streaming when parked: frigate_auto_disable (zero idle CPU/GPU/recordings via Frigate MQTT + MediaMTX on-demand), frigate_record_pause (keep live tile visible, pause Frigate recordings & detect via MQTT), or always_on (legacy).',
    },
    {
        'key': 'DYNAMIC_OFFLINE_CARD',
        'section': 'stream',
        'label': 'Dynamic Parked Status Card',
        'type': 'bool',
        'default': True,
        'description': 'Render a compact 2s status card (state, 12V battery, location, last update) instead of the static offline graphic.',
    },
    {
        'key': 'FRIGATE_MQTT_PREFIX',
        'section': 'stream',
        'label': 'Frigate MQTT Topic Prefix',
        'type': 'str',
        'default': 'frigate',
        'description': 'MQTT topic prefix configured in Frigate (default: frigate).',
    },
    {
        'key': 'FRIGATE_CAMERA_NAME',
        'section': 'stream',
        'label': 'Frigate Camera Name',
        'type': 'str',
        'default': 'comma_dashcam',
        'description': 'Camera name in Frigate to toggle via MQTT when IDLE_STREAM_MODE is enabled.',
    },
    {
        'key': 'FRIGATE_PREROLL_SECONDS',
        'section': 'stream',
        'label': 'Frigate Wake Pre-roll (s)',
        'type': 'int',
        'min': 2,
        'max': 20,
        'default': 6,
        'description': 'Seconds of pre-roll streamed while Frigate connects and locks onto the stream before Frame 0 of a real clip.',
    },
    {
        'key': 'FRIGATE_TAIL_SECONDS',
        'section': 'stream',
        'label': 'Frigate Idle Tail Flush (s)',
        'type': 'int',
        'min': 5,
        'max': 60,
        'default': 15,
        'description': 'Seconds of tail frames streamed after the last clip so Frigate finishes writing the final recording segment before disabling.',
    },
    {
        'key': 'DELETE_CLIPS',
        'section': 'stream',
        'label': 'Delete Streamed Clips',
        'type': 'bool',
        'default': True,
        'description': 'Remove temporary clip files from disk/RAM after streaming to FIFO.',
    },
    {
        'key': 'TIME_RANGE_DAYS',
        'section': 'stream',
        'label': 'Lookback Window (Days)',
        'type': 'int',
        'min': 1,
        'max': 365,
        'default': 3,
        'description': 'How many days back to search for unstreamed driving segments.',
    },
    {
        'key': 'END_TIMEDELTA_MINUTES',
        'section': 'stream',
        'label': 'Upload Delay Buffer (Minutes)',
        'type': 'int',
        'min': 0,
        'max': 1440,
        'default': 2,
        'description': 'Wait time before attempting to fetch the latest uploaded segment.',
    },
    {
        'key': 'CHECK_DATABASE',
        'section': 'stream',
        'label': 'Check Processed Database',
        'type': 'bool',
        'default': True,
        'description': 'Skip segments already recorded in the SQLite processed database.',
    },
    {
        'key': 'STOP_AT_FIRST_PROCESSED',
        'section': 'stream',
        'label': 'Stop at First Processed',
        'type': 'bool',
        'default': True,
        'description': 'Stop scanning older routes when encountering an already-processed segment.',
    },
    {
        'key': 'FONT_SIZE',
        'section': 'stream',
        'label': 'Overlay Font Size',
        'type': 'int',
        'min': 6,
        'max': 72,
        'default': 12,
        'description': 'Font size in pixels for ffmpeg drawtext overlays.',
    },
    # Home Assistant MQTT
    {
        'key': 'ENABLE_MQTT',
        'section': 'mqtt',
        'label': 'Enable MQTT Tracker',
        'type': 'bool',
        'default': False,
        'description': 'Publish vehicle GPS location, battery voltage, ignition, and HA discovery.',
    },
    {
        'key': 'MQTT_HOST',
        'section': 'mqtt',
        'label': 'MQTT Host',
        'type': 'str',
        'default': 'localhost',
        'description': 'Hostname or IP address of your MQTT broker.',
    },
    {
        'key': 'MQTT_PORT',
        'section': 'mqtt',
        'label': 'MQTT Port',
        'type': 'int',
        'min': 1,
        'max': 65535,
        'default': 1883,
        'description': 'TCP port of your MQTT broker.',
    },
    {
        'key': 'MQTT_USER',
        'section': 'mqtt',
        'label': 'MQTT Username',
        'type': 'str',
        'default': '',
        'description': 'Optional MQTT broker username.',
    },
    {
        'key': 'MQTT_PASSWORD',
        'section': 'mqtt',
        'label': 'MQTT Password',
        'type': 'secret',
        'default': '',
        'description': 'Optional MQTT broker password. Leave blank to keep saved password.',
    },
    {
        'key': 'MQTT_DEVICE_NAME',
        'section': 'mqtt',
        'label': 'Device Name',
        'type': 'str',
        'default': '',
        'description': 'Friendly vehicle name in Home Assistant (defaults to Comma <dongle_id>).',
    },
    {
        'key': 'MQTT_DISCOVERY_PREFIX',
        'section': 'mqtt',
        'label': 'HA Discovery Prefix',
        'type': 'str',
        'default': 'homeassistant',
        'description': 'Home Assistant MQTT discovery topic prefix.',
    },
    {
        'key': 'MQTT_STATE_PREFIX',
        'section': 'mqtt',
        'label': 'MQTT State Prefix',
        'type': 'str',
        'default': 'comma',
        'description': 'Base MQTT topic prefix for published state/attributes.',
    },
    {
        'key': 'MQTT_SPEED_UNIT',
        'section': 'mqtt',
        'label': 'Speed Unit',
        'type': 'select',
        'choices': ['km/h', 'mph', 'm/s'],
        'default': 'km/h',
        'description': 'Display unit configured on the Home Assistant speed sensor.',
    },
    {
        'key': 'LOCATION_POLL_INTERVAL',
        'section': 'mqtt',
        'label': 'Location Poll Interval (Seconds)',
        'type': 'int',
        'min': 10,
        'max': 3600,
        'default': 60,
        'description': 'How often comma_mqtt polls vehicle status and GPS coordinates.',
    },
    {
        'key': 'ENABLE_REVERSE_GEOCODE',
        'section': 'mqtt',
        'label': 'Reverse Geocode Address',
        'type': 'bool',
        'default': True,
        'description': 'Look up human-readable street address via OpenStreetMap Nominatim.',
    },
    # Advanced & Web UI
    {
        'key': 'LOG_LEVEL',
        'section': 'advanced',
        'label': 'Log Level',
        'type': 'select',
        'choices': ['DEBUG', 'INFO', 'WARNING', 'ERROR'],
        'default': 'INFO',
        'description': 'Logging verbosity across downloader, MQTT, and auth modules.',
    },
    {
        'key': 'HTTP_REQUEST_RETRIES',
        'section': 'advanced',
        'label': 'HTTP Request Retries',
        'type': 'int',
        'min': 0,
        'max': 50,
        'default': 10,
        'description': 'Maximum automatic retries on transient 5xx API responses.',
    },
    {
        'key': 'DATABASE_PATH',
        'section': 'advanced',
        'label': 'SQLite Database Path',
        'type': 'str',
        'default': '/config/comma_downloads.db',
        'description': 'Path to SQLite database tracking processed segments.',
    },
    {
        'key': 'DOWNLOAD_PATH',
        'section': 'advanced',
        'label': 'Clip Download Directory',
        'type': 'str',
        'default': '/dev/shm/dashcam/clips',
        'description': 'Temporary directory used while downloading/transcoding segments.',
    },
    {
        'key': 'FIFO_PATH',
        'section': 'advanced',
        'label': 'Stream FIFO Path',
        'type': 'str',
        'default': '/dev/shm/new_clip.fifo',
        'description': 'Named pipe path read by MediaMTX.',
    },
    {
        'key': 'WEB_UI_USER',
        'section': 'advanced',
        'label': 'Web UI Username',
        'type': 'str',
        'default': 'admin',
        'description': 'Basic Auth username when WEB_UI_PASSWORD is set.',
    },
    {
        'key': 'WEB_UI_PASSWORD',
        'section': 'advanced',
        'label': 'Web UI Password',
        'type': 'secret',
        'default': '',
        'description': 'Optional password protecting this Web UI (requires restart of Web UI/container if changed).',
    },
]

SCHEMA_BY_KEY = {item['key']: item for item in CONFIG_SCHEMA}


def is_valid_val(v) -> bool:
    return v is not None and str(v).strip() != '' and str(v).strip() not in PLACEHOLDERS


def parse_env_file(path: str) -> dict[str, str]:
    """Parses a .env / config.conf file using stdlib without mutating os.environ."""
    result: dict[str, str] = {}
    if not path or not os.path.isfile(path):
        return result

    with open(path, 'r', encoding='utf-8') as f:
        for raw_line in f:
            line = raw_line.strip()
            if not line or line.startswith('#'):
                continue
            if '=' not in line:
                continue
            key, val = line.split('=', 1)
            key = key.strip()
            if key.startswith('export '):
                key = key[7:].strip()
            if not key:
                continue
            val = val.strip()
            if len(val) >= 2 and val[0] == val[-1] and val[0] in ('"', "'"):
                val = val[1:-1]
            result[key] = val
    return result


def get_active_config_path() -> str:
    """Returns the writable active config file path, preferring /config/config.conf."""
    for c in CONFIG_CANDIDATES:
        if os.path.isfile(c) and os.access(c, os.W_OK):
            return c
    if os.path.isdir('/config') and os.access('/config', os.W_OK):
        return '/config/config.conf'
    return os.path.join(os.getcwd(), 'config.conf')


def _cast_config_value(val: str, fallback, target_type):
    if target_type == bool:
        return val.lower() in ('true', '1', 't', 'y', 'yes')
    if target_type == int:
        try:
            return int(val)
        except ValueError:
            return fallback
    return val


def get_config_with_source(key: str, fallback, type=str, config_path: str | None = None):
    """
    Resolves configuration precedence:
      1. Explicit non-placeholder value in config file ('file')
      2. Valid non-placeholder value in os.environ ('env')
      3. Provided fallback ('default')
    """
    candidates = [config_path] if config_path else CONFIG_CANDIDATES
    for cfg_file in candidates:
        if cfg_file and os.path.isfile(cfg_file):
            try:
                file_vals = parse_env_file(cfg_file)
                file_val = file_vals.get(key)
                if is_valid_val(file_val):
                    return _cast_config_value(str(file_val).strip(), fallback, type), 'file'
            except Exception:
                pass

    env_val = os.environ.get(key)
    if is_valid_val(env_val):
        return _cast_config_value(str(env_val).strip(), fallback, type), 'env'

    return fallback, 'default'


def get_config(key: str, fallback, type=str):
    val, _ = get_config_with_source(key, fallback, type=type)
    return val


def mask_secret(value: str | None, is_jwt: bool = False) -> str:
    if not is_valid_val(value):
        return ''
    raw = str(value).strip()
    if is_jwt:
        if raw.startswith('JWT '):
            raw = raw[4:].strip()
        if len(raw) > 20:
            return f"{raw[:8]}...{raw[-6:]}"
        return '***'
    return '••••••••'


def _is_valid_http_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
        return parsed.scheme in ('http', 'https') and bool(parsed.netloc)
    except Exception:
        return False


def validate_updates(payload: dict) -> tuple[dict[str, str | None], list[str]]:
    """Validates and normalizes configuration updates against CONFIG_SCHEMA."""
    if not isinstance(payload, dict):
        return {}, ['Payload must be a JSON object.']

    normalized: dict[str, str | None] = {}
    errors: list[str] = []

    for key, raw_val in payload.items():
        if key not in SCHEMA_BY_KEY:
            errors.append(f"Unknown configuration key: {key}")
            continue

        spec = SCHEMA_BY_KEY[key]
        ftype = spec['type']

        if raw_val is None:
            if ftype == 'secret':
                continue
            if ftype == 'optional_url':
                normalized[key] = None
                continue
            raw_val = ''

        if isinstance(raw_val, bool):
            val_str = 'True' if raw_val else 'False'
        else:
            val_str = str(raw_val)

        if any(ch in val_str for ch in ('\r', '\n', '\x00')):
            errors.append(f"{key} must not contain newlines or control characters.")
            continue

        val_str = val_str.strip()

        if ftype == 'secret':
            # Blank secret input preserves the existing secret
            if val_str == '':
                continue
            normalized[key] = val_str
        elif ftype == 'bool':
            lower = val_str.lower()
            if lower in ('true', '1', 't', 'y', 'yes'):
                normalized[key] = 'True'
            elif lower in ('false', '0', 'f', 'n', 'no'):
                normalized[key] = 'False'
            else:
                errors.append(f"{key} must be a boolean value.")
        elif ftype == 'int':
            try:
                num = int(val_str)
            except ValueError:
                errors.append(f"{key} must be an integer.")
                continue
            min_v = spec.get('min')
            max_v = spec.get('max')
            if min_v is not None and num < min_v:
                errors.append(f"{key} must be >= {min_v}.")
                continue
            if max_v is not None and num > max_v:
                errors.append(f"{key} must be <= {max_v}.")
                continue
            normalized[key] = str(num)
        elif ftype == 'select':
            choices = spec.get('choices', [])
            if val_str not in choices:
                errors.append(f"{key} must be one of: {', '.join(choices)}.")
                continue
            normalized[key] = val_str
        elif ftype == 'url':
            cleaned = val_str.rstrip('/')
            if not _is_valid_http_url(cleaned):
                errors.append(f"{key} must be a valid http:// or https:// URL.")
                continue
            normalized[key] = cleaned
        elif ftype == 'optional_url':
            if val_str == '':
                normalized[key] = None
            else:
                cleaned = val_str.rstrip('/')
                if not _is_valid_http_url(cleaned):
                    errors.append(f"{key} must be empty or a valid http:// or https:// URL.")
                    continue
                normalized[key] = cleaned
        else:
            normalized[key] = val_str

    return normalized, errors


def _format_env_value(val: str) -> str:
    if any(ch in val for ch in (' ', '\t', '#', '"', "'")):
        escaped = val.replace('\\', '\\\\').replace('"', '\\"')
        return f'"{escaped}"'
    return val


def write_config_file(path: str, updates: dict[str, str | None]) -> None:
    """
    Atomically updates keys in path while preserving comments and unrelated entries.
    Values mapped to None are commented out/unset.
    """
    if not path:
        raise ValueError("Config path is required.")

    existing_lines: list[str] = []
    if os.path.isfile(path):
        with open(path, 'r', encoding='utf-8') as f:
            existing_lines = f.read().splitlines()

    active_key_re = re.compile(r'^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=')
    commented_key_re = re.compile(r'^\s*#\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=')

    # Check which update keys already have an active assignment line
    active_keys_present: set[str] = set()
    for line in existing_lines:
        m = active_key_re.match(line)
        if m and m.group(1) in updates:
            active_keys_present.add(m.group(1))

    new_lines: list[str] = []
    handled_keys: set[str] = set()

    for line in existing_lines:
        m_active = active_key_re.match(line)
        if m_active:
            k = m_active.group(1)
            if k in updates:
                val = updates[k]
                if k in handled_keys:
                    # Drop duplicate active definitions of the same updated key
                    continue
                handled_keys.add(k)
                if val is None:
                    new_lines.append(f"# {k}=")
                else:
                    new_lines.append(f"{k}={_format_env_value(val)}")
                continue

        m_comment = commented_key_re.match(line)
        if m_comment:
            k = m_comment.group(1)
            if k in updates and k not in active_keys_present and k not in handled_keys:
                val = updates[k]
                if val is not None:
                    handled_keys.add(k)
                    new_lines.append(f"{k}={_format_env_value(val)}")
                    continue

        new_lines.append(line)

    # Append remaining new non-None keys not found anywhere in the existing file
    remaining = [k for k, v in updates.items() if k not in handled_keys and v is not None]
    if remaining:
        if new_lines and new_lines[-1].strip() != '':
            new_lines.append('')
        for k in remaining:
            val = updates[k]
            assert val is not None
            new_lines.append(f"{k}={_format_env_value(val)}")

    content = '\n'.join(new_lines) + ('\n' if new_lines else '')
    parent_dir = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent_dir, exist_ok=True)
    tmp_path = f"{path}.{os.getpid()}.tmp"
    try:
        with open(tmp_path, 'w', encoding='utf-8') as f:
            f.write(content)
        os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, path)
    except Exception:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
        raise
