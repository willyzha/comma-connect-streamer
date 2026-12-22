import base64
from datetime import datetime, timezone
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import os
import re
import signal
import sys
import time
from urllib.parse import parse_qs, quote_plus, urlencode, urlparse

import requests

from comma_api import derive_athena_url, get_default_jwt_cache_path, get_location_cache_file
from comma_auth import CommaAuth, DEFAULT_API_URL, is_official_comma_api
from config_manager import (
    CONFIG_SCHEMA,
    SECTION_METADATA,
    get_active_config_path,
    get_config_with_source,
    is_valid_val,
    mask_secret,
    validate_updates,
    write_config_file,
)

logger = logging.getLogger('web_ui')

_SRC_DIR = os.path.dirname(os.path.abspath(__file__))
_ROOT_DIR = os.path.dirname(_SRC_DIR)
_ASSETS_DIR = os.path.join(_ROOT_DIR, 'assets')
_ALLOWED_ASSETS = {
    '/assets/icon-dark.svg': 'icon-dark.svg',
    '/assets/icon.svg': 'icon.svg',
}
MAX_REQUEST_BYTES = 65536
DEFAULT_KONIK_GITHUB_CLIENT_ID = 'Ov23liy0AI1YCd15pypf'
_VALID_OAUTH_HOST_RE = re.compile(r'^[A-Za-z0-9.\-:\[\]]+$')


def _validate_oauth_host(host: str | None) -> str | None:
    if not host:
        return None
    cleaned = str(host).strip()
    if not cleaned or any(ch in cleaned for ch in ('/', '\\', ',', '?', '#', '@', ' ', '\t', '\r', '\n', '\x00')):
        return None
    if not _VALID_OAUTH_HOST_RE.match(cleaned):
        return None
    return cleaned


def build_konik_oauth_url(api_url: str, host: str, client_id: str | None = None) -> str:
    cid = (client_id or DEFAULT_KONIK_GITHUB_CLIENT_ID).strip()
    params = urlencode(
        {
            'client_id': cid,
            'redirect_uri': f"{api_url.rstrip('/')}/v2/auth/h/redirect/",
            'scope': 'read:user user:email',
            'state': f'service,{host}',
        }
    )
    return f"https://github.com/login/oauth/authorize?{params}"


def _is_pid_running(pid_file: str) -> tuple[bool, int | None]:
    if not pid_file or not os.path.isfile(pid_file):
        return False, None
    try:
        with open(pid_file, 'r', encoding='utf-8') as f:
            pid = int(f.read().strip())
        if pid <= 0:
            return False, None
        os.kill(pid, 0)
        return True, pid
    except (ValueError, OSError):
        return False, None


def trigger_worker_reload(pid_dir: str = '/tmp') -> tuple[bool, str]:
    pid_file = os.environ.get('SUPERVISOR_PID_FILE') or os.path.join(pid_dir, 'supervisor.pid')
    running, pid = _is_pid_running(pid_file)
    if not running or pid is None:
        return False, f"Supervisor process not active ({pid_file} missing or stale)."
    try:
        os.kill(pid, signal.SIGUSR1)
        return True, f"Sent SIGUSR1 to supervisor (PID {pid}) to reload workers."
    except OSError as e:
        return False, f"Failed to signal supervisor (PID {pid}): {e}"


def _build_auth_readonly(config_path: str | None) -> tuple[CommaAuth, str, str, int]:
    api_url_raw, _ = get_config_with_source('COMMA_API_URL', DEFAULT_API_URL, config_path=config_path)
    api_url = str(api_url_raw or DEFAULT_API_URL).strip().rstrip('/')
    jwt_key, jwt_src = get_config_with_source('COMMA_JWT_KEY', None, config_path=config_path)
    cache_path, _ = get_config_with_source(
        'JWT_CACHE_PATH', get_default_jwt_cache_path(), config_path=config_path
    )
    auto_refresh_raw, auto_src = get_config_with_source(
        'JWT_AUTO_REFRESH', None, config_path=config_path
    )
    if auto_src == 'default' or auto_refresh_raw is None:
        auto_refresh = None
    else:
        auto_refresh = str(auto_refresh_raw).strip().lower() in ('true', '1', 't', 'y', 'yes')
    threshold_days, _ = get_config_with_source(
        'JWT_REFRESH_THRESHOLD_DAYS', 30, type=int, config_path=config_path
    )
    auth = CommaAuth(
        jwt_key=jwt_key,
        cache_path=cache_path,
        api_url=api_url,
        auto_refresh=auto_refresh,
        refresh_threshold_days=threshold_days,
    )
    return auth, api_url, jwt_src, threshold_days


def build_status_payload(
    config_path: str | None = None,
    pid_dir: str = '/tmp',
    location_cache_path: str | None = None,
) -> dict:
    resolved_cfg = config_path or get_active_config_path()
    auth, api_url, jwt_src, threshold_days = _build_auth_readonly(resolved_cfg)
    athena_cfg, _ = get_config_with_source('COMMA_ATHENA_URL', '', config_path=resolved_cfg)
    athena_url = athena_cfg.rstrip('/') if is_valid_val(athena_cfg) else derive_athena_url(api_url)
    dongle_id, _ = get_config_with_source('COMMA_DONGLE_ID', '', config_path=resolved_cfg)

    cur_token = auth._jwt_key
    cached_token = auth._load_cache()
    token_exp = auth.get_token_expiry(cur_token) if cur_token else None
    now = time.time()
    expired = auth.is_token_expired(cur_token, buffer_seconds=0) if cur_token else True
    days_remaining = round((token_exp - now) / 86400.0, 1) if token_exp is not None else None
    expires_at_utc = (
        datetime.fromtimestamp(token_exp, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
        if token_exp is not None
        else None
    )

    if not cur_token:
        effective_jwt_source = 'none'
    elif cached_token and cur_token == cached_token:
        env_tok = auth._format_token(
            get_config_with_source('COMMA_JWT_KEY', None, config_path=resolved_cfg)[0]
        )
        if env_tok and cur_token == env_tok:
            effective_jwt_source = jwt_src
        else:
            effective_jwt_source = 'cache'
    else:
        effective_jwt_source = jwt_src

    disable_comma, _ = get_config_with_source('DISABLE_COMMA', False, type=bool, config_path=resolved_cfg)
    enable_mqtt, _ = get_config_with_source('ENABLE_MQTT', False, type=bool, config_path=resolved_cfg)

    mediamtx_up, mediamtx_pid = _is_pid_running(os.path.join(pid_dir, 'mediamtx.pid'))
    dl_up, dl_pid = _is_pid_running(os.path.join(pid_dir, 'comma_download.pid'))
    mqtt_up, mqtt_pid = _is_pid_running(os.path.join(pid_dir, 'comma_mqtt.pid'))

    loc_path = location_cache_path or get_location_cache_file()
    last_location = None
    if loc_path and os.path.isfile(loc_path):
        try:
            with open(loc_path, 'r', encoding='utf-8') as f:
                loc_json = json.load(f)
            if isinstance(loc_json, dict) and loc_json.get('lat') is not None:
                last_location = {
                    'lat': loc_json.get('lat'),
                    'lng': loc_json.get('lng'),
                    'speed': loc_json.get('speed'),
                    'bearing': loc_json.get('bearing'),
                    'source': loc_json.get('source'),
                    'device_state': loc_json.get('device_state'),
                    'ignition': loc_json.get('ignition'),
                    'battery_voltage': loc_json.get('battery_voltage'),
                    'time': loc_json.get('time'),
                }
        except Exception:
            last_location = None

    return {
        'config_path': resolved_cfg,
        'api_url': api_url,
        'athena_url': athena_url,
        'is_official_comma': is_official_comma_api(api_url),
        'dongle_id': dongle_id if is_valid_val(dongle_id) else '',
        'jwt': {
            'configured': bool(cur_token),
            'valid': bool(cur_token and not expired),
            'expired': bool(expired) if cur_token else False,
            'expires_at_utc': expires_at_utc,
            'days_remaining': days_remaining,
            'source': effective_jwt_source,
            'masked': mask_secret(cur_token, is_jwt=True),
            'auto_refresh': auth.auto_refresh,
            'refresh_threshold_days': threshold_days,
            'cache_path': auth.cache_path,
        },
        'services': {
            'mediamtx': {'enabled': True, 'running': mediamtx_up, 'pid': mediamtx_pid},
            'downloader': {'enabled': not disable_comma, 'running': dl_up, 'pid': dl_pid},
            'mqtt': {'enabled': enable_mqtt, 'running': mqtt_up, 'pid': mqtt_pid},
        },
        'stream': _read_stream_state(dl_up),
        'last_location': last_location,
    }


def _read_stream_state(dl_up: bool) -> dict:
    default_state = {'active': False, 'queued_clips': 0, 'paused_manual_off': False}
    if not dl_up:
        return default_state
    state_path = '/dev/shm/dashcam/stream_state.json'
    if not os.path.isfile(state_path):
        return default_state
    try:
        with open(state_path, 'r', encoding='utf-8') as f:
            raw = json.load(f)
        if not isinstance(raw, dict):
            return default_state
        return {
            'active': bool(raw.get('active', False)),
            'queued_clips': max(0, int(raw.get('queued_clips', 0) or 0)),
            'paused_manual_off': bool(raw.get('paused_manual_off', False)),
        }
    except Exception:
        return default_state


def build_config_payload(config_path: str | None = None) -> dict:
    resolved_cfg = config_path or get_active_config_path()
    auth, api_url, _, _ = _build_auth_readonly(resolved_cfg)
    fields = []

    for spec in CONFIG_SCHEMA:
        key = spec['key']
        ftype = spec['type']
        default_val = spec['default']
        py_type = bool if ftype == 'bool' else (int if ftype == 'int' else str)
        raw_val, source = get_config_with_source(
            key, default_val, type=py_type, config_path=resolved_cfg
        )

        if key == 'JWT_AUTO_REFRESH' and source == 'default':
            raw_val = not is_official_comma_api(api_url)

        is_secret = ftype == 'secret'
        if is_secret:
            if key == 'COMMA_JWT_KEY':
                has_value = bool(auth._jwt_key)
                masked = mask_secret(auth._jwt_key, is_jwt=True)
            else:
                has_value = is_valid_val(raw_val)
                masked = mask_secret(raw_val, is_jwt=False)
            out_value = ''
        else:
            has_value = is_valid_val(raw_val) if ftype in ('str', 'url', 'optional_url') else True
            masked = ''
            out_value = raw_val

        field_entry = {
            'key': key,
            'section': spec['section'],
            'label': spec['label'],
            'type': ftype,
            'description': spec['description'],
            'value': out_value,
            'source': source,
            'default': default_val,
            'is_secret': is_secret,
            'has_value': has_value,
            'masked': masked,
        }
        if 'choices' in spec:
            field_entry['choices'] = spec['choices']
        if 'min' in spec:
            field_entry['min'] = spec['min']
        if 'max' in spec:
            field_entry['max'] = spec['max']
        fields.append(field_entry)

    return {
        'config_path': resolved_cfg,
        'sections': SECTION_METADATA,
        'fields': fields,
    }


class _ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


class ConfigWebHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        logger.debug("%s - %s", self.address_string(), format % args)

    def _send_common_headers(self):
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Content-Type-Options', 'nosniff')

    def _send_json(self, status_code: int, data: dict):
        body = json.dumps(data).encode('utf-8')
        self.send_response(status_code)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self._send_common_headers()
        self.end_headers()
        self.wfile.write(body)

    def _send_bytes(self, status_code: int, body: bytes, content_type: str):
        self.send_response(status_code)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(body)))
        self._send_common_headers()
        self.end_headers()
        self.wfile.write(body)

    def _send_redirect(self, location: str):
        self.send_response(302)
        self.send_header('Location', location)
        self.send_header('Content-Length', '0')
        self._send_common_headers()
        self.end_headers()

    def _check_auth(self) -> bool:
        cfg_path = self.server.config_path
        pw, _ = get_config_with_source('WEB_UI_PASSWORD', '', config_path=cfg_path)
        if not is_valid_val(pw):
            return True

        expected_user, _ = get_config_with_source('WEB_UI_USER', 'admin', config_path=cfg_path)
        expected_user = str(expected_user or 'admin').strip()
        expected_pw = str(pw).strip()

        auth_header = self.headers.get('Authorization', '')
        if auth_header.startswith('Basic '):
            try:
                decoded = base64.b64decode(auth_header[6:].strip()).decode('utf-8')
                user, provided_pw = decoded.split(':', 1)
                if hmac.compare_digest(user, expected_user) and hmac.compare_digest(
                    provided_pw, expected_pw
                ):
                    return True
            except Exception:
                pass

        body = b'{"ok":false,"error":"Unauthorized"}'
        self.send_response(401)
        self.send_header('WWW-Authenticate', 'Basic realm="Comma Streamer"')
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self._send_common_headers()
        self.end_headers()
        self.wfile.write(body)
        return False

    def _read_json_body(self) -> tuple[dict | None, str | None]:
        raw_len = self.headers.get('Content-Length', '0')
        try:
            length = int(raw_len)
        except ValueError:
            return None, 'Invalid Content-Length header.'
        if length < 0:
            return None, 'Invalid Content-Length header.'
        if length > MAX_REQUEST_BYTES:
            return None, '__TOO_LARGE__'
        if length == 0:
            return {}, None
        raw = self.rfile.read(length)
        try:
            parsed = json.loads(raw.decode('utf-8'))
            if not isinstance(parsed, dict):
                return None, 'Request body must be a JSON object.'
            return parsed, None
        except Exception:
            return None, 'Malformed JSON request body.'

    def do_GET(self):
        if not self._check_auth():
            return

        path = urlparse(self.path).path
        if path == '/':
            self._send_bytes(200, _HTML_PAGE.encode('utf-8'), 'text/html; charset=utf-8')
            return

        if path in _ALLOWED_ASSETS:
            asset_file = os.path.join(_ASSETS_DIR, _ALLOWED_ASSETS[path])
            if os.path.isfile(asset_file):
                with open(asset_file, 'rb') as f:
                    self._send_bytes(200, f.read(), 'image/svg+xml')
                return
            self._send_json(404, {'ok': False, 'error': 'Asset not found.'})
            return

        if path == '/api/status':
            payload = build_status_payload(
                config_path=self.server.config_path,
                pid_dir=self.server.pid_dir,
                location_cache_path=self.server.location_cache_path,
            )
            self._send_json(200, payload)
            return

        if path == '/api/config':
            payload = build_config_payload(config_path=self.server.config_path)
            self._send_json(200, payload)
            return

        if path == '/api/konik-oauth-url':
            self._handle_konik_oauth_url()
            return

        if path in ('/auth', '/auth/'):
            self._handle_konik_oauth_callback()
            return

        if path == '/api/devices':
            self._handle_get_devices()
            return

        self._send_json(404, {'ok': False, 'error': 'Not found.'})

    def do_POST(self):
        if not self._check_auth():
            return

        path = urlparse(self.path).path
        body, err = self._read_json_body()
        if err == '__TOO_LARGE__':
            self._send_json(413, {'ok': False, 'error': 'Request body too large.'})
            return
        if err is not None or body is None:
            self._send_json(400, {'ok': False, 'error': err or 'Invalid request.'})
            return

        if path == '/api/config':
            self._handle_save_config(body)
            return
        if path == '/api/test-connection':
            self._handle_test_connection(body)
            return
        if path == '/api/refresh-jwt':
            self._handle_refresh_jwt()
            return
        if path == '/api/restart':
            ok, msg = trigger_worker_reload(pid_dir=self.server.pid_dir)
            self._send_json(200, {'ok': ok, 'message': msg})
            return

        self._send_json(404, {'ok': False, 'error': 'Not found.'})

    def _handle_save_config(self, body: dict):
        values = body.get('values', body if 'values' not in body and 'restart' not in body else {})
        if not isinstance(values, dict):
            self._send_json(400, {'ok': False, 'errors': ['"values" must be an object.']})
            return

        normalized, errors = validate_updates(values)
        if errors:
            self._send_json(400, {'ok': False, 'errors': errors})
            return

        target_cfg = self.server.config_path or get_active_config_path()
        try:
            write_config_file(target_cfg, normalized)
        except Exception as e:
            self._send_json(500, {'ok': False, 'errors': [f'Failed to write config: {e}']})
            return

        # Clear cached JWT when the user explicitly enters a new COMMA_JWT_KEY
        if 'COMMA_JWT_KEY' in normalized:
            cache_path, _ = get_config_with_source(
                'JWT_CACHE_PATH', get_default_jwt_cache_path(), config_path=target_cfg
            )
            if cache_path and os.path.isfile(cache_path):
                try:
                    os.remove(cache_path)
                except OSError:
                    pass

        do_restart = bool(body.get('restart', True))
        reloaded = False
        reload_msg = 'Saved without restarting workers.'
        if do_restart:
            reloaded, reload_msg = trigger_worker_reload(pid_dir=self.server.pid_dir)

        self._send_json(
            200,
            {
                'ok': True,
                'config_path': target_cfg,
                'saved_keys': sorted(normalized.keys()),
                'reloaded': reloaded,
                'reload_message': reload_msg,
            },
        )

    def _handle_test_connection(self, body: dict):
        resolved_cfg = self.server.config_path or get_active_config_path()
        auth, default_api_url, _, _ = _build_auth_readonly(resolved_cfg)

        api_url = str(body.get('api_url') or default_api_url).strip().rstrip('/')
        parsed = urlparse(api_url)
        if parsed.scheme not in ('http', 'https') or not parsed.netloc:
            self._send_json(400, {'ok': False, 'error': 'Invalid API URL.'})
            return

        dongle_id = str(
            body.get('dongle_id')
            or get_config_with_source('COMMA_DONGLE_ID', '', config_path=resolved_cfg)[0]
            or ''
        ).strip()
        if not is_valid_val(dongle_id):
            self._send_json(400, {'ok': False, 'error': 'Dongle ID is not configured.'})
            return

        override_jwt = body.get('jwt_key')
        if is_valid_val(override_jwt):
            token = auth._format_token(override_jwt)
        else:
            token = auth._jwt_key

        if not token:
            self._send_json(400, {'ok': False, 'error': 'JWT token is not configured.'})
            return

        endpoint = f"{api_url}/v1.1/devices/{dongle_id}/"
        try:
            resp = requests.get(endpoint, headers={'Authorization': token}, timeout=10)
            if resp.status_code == 200:
                data = resp.json() if resp.content else {}
                last_ping = data.get('last_athena_ping')
                ping_age = int(max(0, time.time() - last_ping)) if isinstance(last_ping, (int, float)) else None
                self._send_json(
                    200,
                    {
                        'ok': True,
                        'status_code': 200,
                        'api_url': api_url,
                        'dongle_id': data.get('dongle_id', dongle_id),
                        'device_alias': data.get('alias', ''),
                        'is_paired': data.get('is_paired'),
                        'online': data.get('online'),
                        'last_athena_ping_age_s': ping_age,
                        'error': None,
                    },
                )
            else:
                self._send_json(
                    200,
                    {
                        'ok': False,
                        'status_code': resp.status_code,
                        'api_url': api_url,
                        'dongle_id': dongle_id,
                        'error': f"API returned HTTP {resp.status_code}.",
                    },
                )
        except Exception as e:
            self._send_json(
                200,
                {
                    'ok': False,
                    'status_code': None,
                    'api_url': api_url,
                    'dongle_id': dongle_id,
                    'error': str(e),
                },
            )

    def _handle_refresh_jwt(self):
        resolved_cfg = self.server.config_path or get_active_config_path()
        auth, api_url, _, _ = _build_auth_readonly(resolved_cfg)
        if is_official_comma_api(api_url):
            self._send_json(
                400,
                {
                    'ok': False,
                    'error': 'Rolling JWT refresh via /v2/user/token is only supported for Konik (non-Comma Connect) backends.',
                },
            )
            return

        if not auth._jwt_key or auth.is_token_expired(auth._jwt_key, buffer_seconds=0):
            self._send_json(
                400,
                {
                    'ok': False,
                    'error': 'No valid unexpired JWT available to refresh. Save a fresh COMMA_JWT_KEY first.',
                },
            )
            return

        auth.auto_refresh = True
        if auth.refresh_via_api():
            exp = auth.get_token_expiry(auth._jwt_key)
            now = time.time()
            self._send_json(
                200,
                {
                    'ok': True,
                    'expires_at_utc': (
                        datetime.fromtimestamp(exp, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
                        if exp is not None
                        else None
                    ),
                    'days_remaining': round((exp - now) / 86400.0, 1) if exp is not None else None,
                    'masked': mask_secret(auth._jwt_key, is_jwt=True),
                },
            )
            return

        self._send_json(
            502,
            {'ok': False, 'error': 'Failed to refresh JWT via Konik /v2/user/token.'},
        )

    def _handle_konik_oauth_url(self):
        resolved_cfg = self.server.config_path or get_active_config_path()
        query = parse_qs(urlparse(self.path).query)
        raw_host = (query.get('host') or [self.headers.get('Host', '')])[0]
        valid_host = _validate_oauth_host(raw_host)
        if not valid_host:
            self._send_json(400, {'ok': False, 'error': 'Invalid host for OAuth callback.'})
            return

        api_url_raw, _ = get_config_with_source(
            'COMMA_API_URL', DEFAULT_API_URL, config_path=resolved_cfg
        )
        api_url = str(api_url_raw or DEFAULT_API_URL).strip().rstrip('/')
        if is_official_comma_api(api_url):
            self._send_json(
                400,
                {
                    'ok': False,
                    'error': 'Konik GitHub OAuth login requires a Konik API URL (not official Comma Connect).',
                },
            )
            return

        client_id, _ = get_config_with_source(
            'KONIK_GITHUB_CLIENT_ID', DEFAULT_KONIK_GITHUB_CLIENT_ID, config_path=resolved_cfg
        )
        url = build_konik_oauth_url(api_url, valid_host, client_id=str(client_id or DEFAULT_KONIK_GITHUB_CLIENT_ID))
        self._send_json(200, {'ok': True, 'url': url, 'api_url': api_url})

    def _handle_konik_oauth_callback(self):
        resolved_cfg = self.server.config_path or get_active_config_path()
        query = parse_qs(urlparse(self.path).query)
        code = (query.get('code') or [''])[0].strip()
        provider = (query.get('provider') or ['h'])[0].strip() or 'h'

        if not code:
            self._send_redirect('/?oauth_error=' + quote_plus('Missing authorization code.'))
            return

        api_url_raw, _ = get_config_with_source(
            'COMMA_API_URL', DEFAULT_API_URL, config_path=resolved_cfg
        )
        api_url = str(api_url_raw or DEFAULT_API_URL).strip().rstrip('/')
        if is_official_comma_api(api_url):
            api_url = DEFAULT_API_URL

        try:
            resp = requests.post(
                f"{api_url}/v2/auth/",
                data={'code': code, 'provider': provider},
                timeout=15,
            )
            if resp.status_code != 200:
                self._send_redirect(
                    '/?oauth_error=' + quote_plus(f'Konik auth exchange returned HTTP {resp.status_code}.')
                )
                return
            payload = resp.json() if resp.content else {}
            raw_token = payload.get('access_token') if isinstance(payload, dict) else None
        except Exception:
            self._send_redirect('/?oauth_error=' + quote_plus('Failed to contact Konik auth endpoint.'))
            return

        validator = CommaAuth(jwt_key=raw_token, cache_path=None, api_url=api_url)
        formatted = validator._format_token(raw_token)
        stripped = validator._strip_prefix(formatted)
        if not stripped or len(stripped.split('.')) != 3 or validator.is_token_expired(formatted, buffer_seconds=60):
            self._send_redirect('/?oauth_error=' + quote_plus('Konik returned an invalid or expired JWT.'))
            return

        devices = []
        try:
            dev_resp = requests.get(
                f"{api_url}/v1/me/devices",
                headers={'Authorization': formatted},
                timeout=10,
            )
            if dev_resp.status_code == 200:
                dev_json = dev_resp.json()
                if isinstance(dev_json, list):
                    devices = [d for d in dev_json if isinstance(d, dict) and d.get('dongle_id')]
        except Exception:
            devices = []

        updates: dict[str, str | None] = {
            'COMMA_JWT_KEY': stripped,
            'COMMA_API_URL': api_url,
        }
        cur_dongle, _ = get_config_with_source('COMMA_DONGLE_ID', '', config_path=resolved_cfg)
        device_ids = [str(d['dongle_id']).strip() for d in devices if str(d.get('dongle_id', '')).strip()]
        if len(device_ids) == 1 and (not is_valid_val(cur_dongle) or str(cur_dongle).strip() not in device_ids):
            updates['COMMA_DONGLE_ID'] = device_ids[0]

        try:
            write_config_file(resolved_cfg, updates)
        except Exception:
            self._send_redirect('/?oauth_error=' + quote_plus('Failed to save updated configuration file.'))
            return

        cache_path, _ = get_config_with_source(
            'JWT_CACHE_PATH', get_default_jwt_cache_path(), config_path=resolved_cfg
        )
        if cache_path and os.path.isfile(cache_path):
            try:
                os.remove(cache_path)
            except OSError:
                pass

        trigger_worker_reload(pid_dir=self.server.pid_dir)
        self._send_redirect('/?oauth_ok=1')

    def _handle_get_devices(self):
        resolved_cfg = self.server.config_path or get_active_config_path()
        auth, api_url, _, _ = _build_auth_readonly(resolved_cfg)
        if not auth._jwt_key:
            self._send_json(400, {'ok': False, 'error': 'No JWT configured.'})
            return

        try:
            resp = requests.get(
                f"{api_url}/v1/me/devices",
                headers={'Authorization': auth._jwt_key},
                timeout=10,
            )
            if resp.status_code != 200:
                self._send_json(
                    502,
                    {'ok': False, 'error': f'Devices endpoint returned HTTP {resp.status_code}.'},
                )
                return
            raw_devices = resp.json()
            devices = []
            if isinstance(raw_devices, list):
                for d in raw_devices:
                    if not isinstance(d, dict):
                        continue
                    did = d.get('dongle_id')
                    if not did:
                        continue
                    devices.append(
                        {
                            'dongle_id': str(did),
                            'alias': str(d.get('alias') or ''),
                            'online': bool(d.get('online', False)),
                            'is_paired': bool(d.get('is_paired', False)),
                            'device_type': str(d.get('device_type') or ''),
                        }
                    )
            self._send_json(200, {'ok': True, 'devices': devices})
        except Exception as e:
            self._send_json(502, {'ok': False, 'error': f'Failed to fetch devices: {e}'})


def create_server(
    host: str = '0.0.0.0',
    port: int = 8080,
    config_path: str | None = None,
    pid_dir: str = '/tmp',
    location_cache_path: str | None = None,
) -> ThreadingHTTPServer:
    server = _ReusableThreadingHTTPServer((host, int(port)), ConfigWebHandler)
    server.config_path = config_path
    server.pid_dir = pid_dir
    server.location_cache_path = location_cache_path
    return server


def main():
    log_level_str, _ = get_config_with_source('LOG_LEVEL', 'INFO')
    logging.basicConfig(
        format='[%(asctime)s] [%(name)s] %(message)s',
        datefmt='%m/%d/%Y %I:%M:%S %p',
        level=getattr(logging, str(log_level_str).upper(), logging.INFO),
    )
    host, _ = get_config_with_source('WEB_UI_HOST', '0.0.0.0')
    port, _ = get_config_with_source('WEB_UI_PORT', 8080, type=int)

    server = create_server(host=str(host), port=int(port))

    def _shutdown_handler(signum, _frame):
        logger.info("Received signal %s, shutting down Web UI...", signum)
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _shutdown_handler)
    signal.signal(signal.SIGINT, _shutdown_handler)

    logger.info("Starting Comma Streamer Config Web UI on http://%s:%s", host, port)
    try:
        server.serve_forever(poll_interval=0.5)
    except SystemExit:
        pass
    finally:
        server.server_close()


_HTML_PAGE = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Comma / Konik Streamer Config</title>
  <style>
    :root {
      --bg: #0d1117;
      --surface: #161b22;
      --surface-2: #1f2630;
      --border: #30363d;
      --text: #e6edf3;
      --muted: #8b949e;
      --accent: #3fb950;
      --accent-blue: #58a6ff;
      --warn: #d29922;
      --danger: #f85149;
      --radius: 10px;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      padding: 0 0 88px 0;
      background: var(--bg);
      color: var(--text);
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      font-size: 14px;
      line-height: 1.45;
    }
    .wrap { max-width: 1060px; margin: 0 auto; padding: 20px 16px; }
    header {
      display: flex; align-items: center; justify-content: space-between;
      flex-wrap: wrap; gap: 12px; margin-bottom: 18px;
      border-bottom: 1px solid var(--border); padding-bottom: 14px;
    }
    .brand { display: flex; align-items: center; gap: 12px; }
    .brand img { width: 38px; height: 38px; }
    .brand h1 { margin: 0; font-size: 19px; font-weight: 600; }
    .brand .sub { font-size: 12px; color: var(--muted); }
    .badge {
      display: inline-block; padding: 2px 8px; border-radius: 999px;
      font-size: 11px; font-weight: 600; border: 1px solid var(--border);
      background: var(--surface-2); color: var(--muted);
    }
    .badge.ok { color: var(--accent); border-color: rgba(63,185,80,.4); background: rgba(63,185,80,.1); }
    .badge.warn { color: var(--warn); border-color: rgba(210,153,34,.4); background: rgba(210,153,34,.1); }
    .badge.err { color: var(--danger); border-color: rgba(248,81,73,.4); background: rgba(248,81,73,.1); }
    .badge.info { color: var(--accent-blue); border-color: rgba(88,166,255,.4); background: rgba(88,166,255,.1); }
    .grid {
      display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
      gap: 12px; margin-bottom: 16px;
    }
    .card {
      background: var(--surface); border: 1px solid var(--border);
      border-radius: var(--radius); padding: 14px;
    }
    .card h2 {
      margin: 0 0 8px 0; font-size: 12px; text-transform: uppercase;
      letter-spacing: .05em; color: var(--muted);
    }
    .kv { font-size: 13px; margin: 4px 0; word-break: break-word; }
    .kv strong { color: var(--text); }
    .actions {
      display: flex; flex-wrap: wrap; gap: 10px; margin-bottom: 18px; align-items: center;
    }
    button {
      cursor: pointer; border-radius: 7px; border: 1px solid var(--border);
      background: var(--surface-2); color: var(--text); padding: 8px 14px;
      font-size: 13px; font-weight: 500;
    }
    button:hover { border-color: var(--accent-blue); }
    button:disabled { opacity: .55; cursor: not-allowed; }
    button.primary { background: #238636; border-color: #2ea043; color: #fff; font-weight: 600; }
    button.primary:hover { background: #2ea043; }
    .banner {
      display: none; padding: 10px 14px; border-radius: 8px; margin-bottom: 16px;
      border: 1px solid var(--border); font-size: 13px;
    }
    .banner.show { display: block; }
    .banner.ok { background: rgba(63,185,80,.12); border-color: rgba(63,185,80,.45); color: #aff5b4; }
    .banner.err { background: rgba(248,81,73,.12); border-color: rgba(248,81,73,.45); color: #ffdcd7; }
    .banner.info { background: rgba(88,166,255,.12); border-color: rgba(88,166,255,.45); color: #cae8ff; }
    .section-card {
      background: var(--surface); border: 1px solid var(--border);
      border-radius: var(--radius); padding: 16px; margin-bottom: 16px;
    }
    .section-header { margin-bottom: 14px; border-bottom: 1px solid var(--border); padding-bottom: 8px; }
    .section-header h3 { margin: 0; font-size: 16px; }
    .section-header p { margin: 3px 0 0 0; font-size: 12px; color: var(--muted); }
    .fields {
      display: grid; grid-template-columns: repeat(auto-fit, minmax(290px, 1fr)); gap: 14px;
    }
    .field { display: flex; flex-direction: column; gap: 5px; }
    .field-top { display: flex; justify-content: space-between; align-items: center; gap: 8px; }
    .field label { font-size: 13px; font-weight: 500; }
    .field .desc { font-size: 11.5px; color: var(--muted); }
    input[type="text"], input[type="number"], input[type="password"], select {
      width: 100%; background: var(--bg); color: var(--text);
      border: 1px solid var(--border); border-radius: 6px; padding: 8px 10px;
      font-size: 13px; font-family: inherit;
    }
    input:focus, select:focus { outline: none; border-color: var(--accent-blue); }
    .toggle-row {
      display: flex; align-items: center; gap: 8px; padding: 6px 0;
    }
    .toggle-row input[type="checkbox"] { width: 16px; height: 16px; accent-color: var(--accent); }
    .preset-row {
      display: flex; flex-wrap: wrap; gap: 8px; align-items: center; margin-bottom: 12px;
      padding: 10px; background: var(--surface-2); border-radius: 8px;
    }
    .sticky-bar {
      position: fixed; bottom: 0; left: 0; right: 0;
      background: rgba(22, 27, 34, .95); backdrop-filter: blur(6px);
      border-top: 1px solid var(--border); padding: 12px 16px;
    }
    .sticky-inner {
      max-width: 1060px; margin: 0 auto; display: flex;
      justify-content: space-between; align-items: center; gap: 12px; flex-wrap: wrap;
    }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12px; }
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div class="brand">
        <img src="/assets/icon-dark.svg" alt="Logo">
        <div>
          <h1>Comma / Konik Streamer <span id="backend-badge" class="badge info">Loading...</span></h1>
          <div class="sub">Zero-polling low-power configuration console &bull; <span id="cfg-path" class="mono"></span></div>
        </div>
      </div>
      <button type="button" id="btn-refresh-status">Refresh Status</button>
    </header>

    <div id="banner" class="banner"></div>

    <div class="grid">
      <div class="card">
        <h2>Backend &amp; Device</h2>
        <div class="kv">API: <strong id="st-api" class="mono">-</strong></div>
        <div class="kv">Athena: <strong id="st-athena" class="mono">-</strong></div>
        <div class="kv">Dongle: <strong id="st-dongle" class="mono">-</strong></div>
      </div>
      <div class="card">
        <h2>JWT Health</h2>
        <div class="kv">State: <span id="st-jwt-badge" class="badge">-</span> <span id="st-jwt-src" class="badge">-</span></div>
        <div class="kv">Token: <strong id="st-jwt-mask" class="mono">-</strong></div>
        <div class="kv">Expires: <strong id="st-jwt-exp">-</strong></div>
      </div>
      <div class="card">
        <h2>Container Services</h2>
        <div class="kv">MediaMTX: <span id="svc-mediamtx" class="badge">-</span></div>
        <div class="kv">Downloader: <span id="svc-downloader" class="badge">-</span></div>
        <div class="kv">MQTT Bridge: <span id="svc-mqtt" class="badge">-</span></div>
      </div>
      <div class="card">
        <h2>Last Known Location</h2>
        <div class="kv">Coords: <strong id="st-loc-coords">-</strong></div>
        <div class="kv">State: <strong id="st-loc-state">-</strong></div>
        <div class="kv">Battery / Src: <strong id="st-loc-meta">-</strong></div>
      </div>
    </div>

    <div class="actions">
      <button type="button" id="btn-konik-login" class="primary">Sign in with Konik (GitHub)</button>
      <button type="button" id="btn-fetch-devices">Fetch Paired Devices</button>
      <button type="button" id="btn-test-conn">Test Connection</button>
      <button type="button" id="btn-refresh-jwt">Refresh JWT Now (Konik)</button>
      <button type="button" id="btn-restart-workers">Restart Workers</button>
    </div>

    <div id="device-picker" class="preset-row" style="display:none;"></div>

    <form id="cfg-form"></form>
  </div>

  <div class="sticky-bar">
    <div class="sticky-inner">
      <label class="toggle-row" style="padding:0;">
        <input type="checkbox" id="chk-restart" checked>
        <span>Restart downloader/MQTT workers after saving (keeps MediaMTX stream alive)</span>
      </label>
      <button type="button" id="btn-save" class="primary">Save Configuration</button>
    </div>
  </div>

  <script>
    const $ = (id) => document.getElementById(id);
    let schemaFields = [];

    function showBanner(msg, kind = 'info') {
      const b = $('banner');
      b.className = 'banner show ' + kind;
      b.textContent = msg;
    }

    function setSvcBadge(el, svc) {
      if (!svc) { el.className = 'badge'; el.textContent = 'unknown'; return; }
      if (!svc.enabled) { el.className = 'badge'; el.textContent = 'disabled'; return; }
      if (svc.running) {
        el.className = 'badge ok';
        el.textContent = svc.pid ? 'running (PID ' + svc.pid + ')' : 'running';
      } else {
        el.className = 'badge err';
        el.textContent = 'stopped';
      }
    }

    function renderStatus(st) {
      $('cfg-path').textContent = st.config_path || '';
      $('backend-badge').textContent = st.is_official_comma ? 'Comma Connect' : 'Konik';
      $('backend-badge').className = 'badge ' + (st.is_official_comma ? 'warn' : 'ok');
      $('st-api').textContent = st.api_url || '-';
      $('st-athena').textContent = st.athena_url || '-';
      $('st-dongle').textContent = st.dongle_id || '(not set)';

      const jwt = st.jwt || {};
      const jb = $('st-jwt-badge');
      if (!jwt.configured) {
        jb.className = 'badge err'; jb.textContent = 'missing';
      } else if (jwt.expired) {
        jb.className = 'badge err'; jb.textContent = 'expired';
      } else if (jwt.days_remaining !== null && jwt.days_remaining < (jwt.refresh_threshold_days || 30)) {
        jb.className = 'badge warn'; jb.textContent = jwt.days_remaining + 'd left';
      } else {
        jb.className = 'badge ok'; jb.textContent = jwt.days_remaining !== null ? jwt.days_remaining + 'd left' : 'valid';
      }
      $('st-jwt-src').textContent = jwt.source || '-';
      $('st-jwt-mask').textContent = jwt.masked || '(none)';
      $('st-jwt-exp').textContent = jwt.expires_at_utc || '-';
      $('btn-refresh-jwt').disabled = !!st.is_official_comma;
      $('btn-konik-login').disabled = !!st.is_official_comma;

      const svcs = st.services || {};
      setSvcBadge($('svc-mediamtx'), svcs.mediamtx);
      setSvcBadge($('svc-downloader'), svcs.downloader);
      setSvcBadge($('svc-mqtt'), svcs.mqtt);

      const loc = st.last_location;
      if (loc) {
        $('st-loc-coords').textContent = Number(loc.lat).toFixed(5) + ', ' + Number(loc.lng).toFixed(5);
        $('st-loc-state').textContent = loc.device_state || '-';
        const v = loc.battery_voltage != null ? loc.battery_voltage + 'V' : 'n/a';
        $('st-loc-meta').textContent = v + ' / ' + (loc.source || '-');
      } else {
        $('st-loc-coords').textContent = 'none cached';
        $('st-loc-state').textContent = '-';
        $('st-loc-meta').textContent = '-';
      }
    }

    function updateDerivedAthenaPreview() {
      const apiInput = $('field-COMMA_API_URL');
      const athenaInput = $('field-COMMA_ATHENA_URL');
      const preview = $('athena-preview');
      if (!apiInput || !preview) return;
      const customAthena = athenaInput ? athenaInput.value.trim() : '';
      if (customAthena) {
        preview.textContent = customAthena;
        return;
      }
      const api = apiInput.value.trim().replace(/\\/+$/, '');
      if (/(\\.|^)(commadotai\\.com|comma\\.ai)$/i.test((() => { try { return new URL(api).hostname; } catch { return ''; } })())) {
        preview.textContent = 'https://athena.comma.ai (auto)';
      } else {
        preview.textContent = (api || 'https://api.konik.ai') + '/ws (auto)';
      }
    }

    function renderConfigForm(data) {
      schemaFields = data.fields || [];
      const form = $('cfg-form');
      form.innerHTML = '';

      for (const sec of (data.sections || [])) {
        const card = document.createElement('div');
        card.className = 'section-card';
        const hdr = document.createElement('div');
        hdr.className = 'section-header';
        hdr.innerHTML = '<h3></h3><p></p>';
        hdr.querySelector('h3').textContent = sec.title;
        hdr.querySelector('p').textContent = sec.description;
        card.appendChild(hdr);

        if (sec.id === 'connection') {
          const preset = document.createElement('div');
          preset.className = 'preset-row';
          preset.innerHTML =
            '<span style="font-size:12px;color:var(--muted);">Backend Preset:</span>' +
            '<select id="backend-preset" style="width:auto;min-width:210px;">' +
              '<option value="konik">Konik (https://api.konik.ai)</option>' +
              '<option value="comma">Comma Connect (https://api.commadotai.com)</option>' +
              '<option value="custom">Custom URL</option>' +
            '</select>' +
            '<span style="font-size:12px;color:var(--muted);">Effective Athena: <strong id="athena-preview" class="mono"></strong></span>';
          card.appendChild(preset);
        }

        const grid = document.createElement('div');
        grid.className = 'fields';

        for (const f of schemaFields.filter(x => x.section === sec.id)) {
          const wrap = document.createElement('div');
          wrap.className = 'field';

          const top = document.createElement('div');
          top.className = 'field-top';
          const lbl = document.createElement('label');
          lbl.setAttribute('for', 'field-' + f.key);
          lbl.textContent = f.label;
          const src = document.createElement('span');
          src.className = 'badge ' + (f.source === 'file' ? 'ok' : (f.source === 'env' ? 'info' : ''));
          src.textContent = f.source;
          top.appendChild(lbl);
          top.appendChild(src);
          wrap.appendChild(top);

          if (f.type === 'bool') {
            const row = document.createElement('label');
            row.className = 'toggle-row';
            const inp = document.createElement('input');
            inp.type = 'checkbox';
            inp.id = 'field-' + f.key;
            inp.checked = !!f.value;
            const txt = document.createElement('span');
            txt.textContent = f.key;
            txt.className = 'mono';
            row.appendChild(inp);
            row.appendChild(txt);
            wrap.appendChild(row);
          } else if (f.type === 'select') {
            const sel = document.createElement('select');
            sel.id = 'field-' + f.key;
            for (const ch of (f.choices || [])) {
              const opt = document.createElement('option');
              opt.value = ch;
              opt.textContent = ch;
              if (String(f.value) === String(ch)) opt.selected = true;
              sel.appendChild(opt);
            }
            wrap.appendChild(sel);
          } else {
            const inp = document.createElement('input');
            inp.id = 'field-' + f.key;
            inp.type = f.type === 'int' ? 'number' : (f.type === 'secret' ? 'password' : 'text');
            if (f.type === 'int') {
              if (f.min != null) inp.min = f.min;
              if (f.max != null) inp.max = f.max;
            }
            if (f.type === 'secret') {
              inp.value = '';
              inp.placeholder = f.has_value
                ? ('Saved (' + (f.masked || 'set') + ') - leave blank to keep current')
                : 'Not set';
            } else {
              inp.value = f.value == null ? '' : String(f.value);
            }
            wrap.appendChild(inp);
          }

          const desc = document.createElement('div');
          desc.className = 'desc';
          desc.textContent = f.description;
          wrap.appendChild(desc);
          grid.appendChild(wrap);
        }

        card.appendChild(grid);
        form.appendChild(card);
      }

      const presetSel = $('backend-preset');
      const apiInp = $('field-COMMA_API_URL');
      const athenaInp = $('field-COMMA_ATHENA_URL');
      if (presetSel && apiInp) {
        const syncPreset = () => {
          const cur = apiInp.value.trim().replace(/\\/+$/, '');
          if (cur === 'https://api.konik.ai') presetSel.value = 'konik';
          else if (cur === 'https://api.commadotai.com') presetSel.value = 'comma';
          else presetSel.value = 'custom';
          updateDerivedAthenaPreview();
        };
        syncPreset();
        presetSel.addEventListener('change', () => {
          if (presetSel.value === 'konik') apiInp.value = 'https://api.konik.ai';
          else if (presetSel.value === 'comma') apiInp.value = 'https://api.commadotai.com';
          updateDerivedAthenaPreview();
        });
        apiInp.addEventListener('input', syncPreset);
        if (athenaInp) athenaInp.addEventListener('input', updateDerivedAthenaPreview);
      }
    }

    async function loadAll() {
      const [stResp, cfgResp] = await Promise.all([
        fetch('/api/status'),
        fetch('/api/config'),
      ]);
      if (!stResp.ok || !cfgResp.ok) {
        showBanner('Failed to load status or configuration.', 'err');
        return;
      }
      renderStatus(await stResp.json());
      renderConfigForm(await cfgResp.json());
    }

    function collectValues() {
      const out = {};
      for (const f of schemaFields) {
        const el = $('field-' + f.key);
        if (!el) continue;
        if (f.type === 'bool') {
          out[f.key] = el.checked;
        } else {
          out[f.key] = el.value;
        }
      }
      return out;
    }

    $('btn-refresh-status').addEventListener('click', async () => {
      try {
        const resp = await fetch('/api/status');
        if (resp.ok) {
          renderStatus(await resp.json());
          showBanner('Status refreshed.', 'info');
        }
      } catch (e) {
        showBanner('Error refreshing status: ' + e.message, 'err');
      }
    });

    $('btn-save').addEventListener('click', async () => {
      try {
        const resp = await fetch('/api/config', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({
            values: collectValues(),
            restart: $('chk-restart').checked,
          }),
        });
        const data = await resp.json();
        if (!resp.ok || !data.ok) {
          const errs = (data.errors || [data.error || 'Save failed']).join(' ');
          showBanner(errs, 'err');
          return;
        }
        showBanner('Configuration saved (' + data.saved_keys.length + ' settings). ' + data.reload_message, 'ok');
        await loadAll();
      } catch (e) {
        showBanner('Save failed: ' + e.message, 'err');
      }
    });

    $('btn-test-conn').addEventListener('click', async () => {
      showBanner('Testing connection to API...', 'info');
      try {
        const payload = {
          api_url: $('field-COMMA_API_URL') ? $('field-COMMA_API_URL').value : '',
          dongle_id: $('field-COMMA_DONGLE_ID') ? $('field-COMMA_DONGLE_ID').value : '',
          jwt_key: $('field-COMMA_JWT_KEY') ? $('field-COMMA_JWT_KEY').value : '',
        };
        const resp = await fetch('/api/test-connection', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify(payload),
        });
        const data = await resp.json();
        if (data.ok) {
          const alias = data.device_alias ? (' (' + data.device_alias + ')') : '';
          const ping = data.last_athena_ping_age_s != null ? (', last Athena ping ' + data.last_athena_ping_age_s + 's ago') : '';
          showBanner('Connection OK: ' + data.dongle_id + alias + ping, 'ok');
        } else {
          showBanner('Connection test failed: ' + (data.error || ('HTTP ' + data.status_code)), 'err');
        }
      } catch (e) {
        showBanner('Connection test error: ' + e.message, 'err');
      }
    });

    $('btn-refresh-jwt').addEventListener('click', async () => {
      showBanner('Refreshing JWT via Konik /v2/user/token...', 'info');
      try {
        const resp = await fetch('/api/refresh-jwt', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: '{}' });
        const data = await resp.json();
        if (data.ok) {
          showBanner('JWT refreshed (' + data.masked + '), expires ' + data.expires_at_utc, 'ok');
          await loadAll();
        } else {
          showBanner(data.error || 'JWT refresh failed.', 'err');
        }
      } catch (e) {
        showBanner('JWT refresh error: ' + e.message, 'err');
      }
    });

    async function fetchPairedDevices(showIfEmpty = true) {
      const picker = $('device-picker');
      try {
        const resp = await fetch('/api/devices');
        const data = await resp.json();
        if (!resp.ok || !data.ok) {
          if (showIfEmpty) showBanner(data.error || 'Could not fetch devices.', 'err');
          return;
        }
        const devices = data.devices || [];
        picker.innerHTML = '';
        if (devices.length === 0) {
          if (showIfEmpty) showBanner('No paired devices returned by account.', 'info');
          picker.style.display = 'none';
          return;
        }
        const label = document.createElement('span');
        label.style.fontSize = '12px';
        label.style.color = 'var(--muted)';
        label.textContent = 'Paired Devices (click to select):';
        picker.appendChild(label);
        for (const d of devices) {
          const btn = document.createElement('button');
          btn.type = 'button';
          const name = d.alias ? (d.alias + ' (' + d.dongle_id + ')') : d.dongle_id;
          btn.textContent = name + (d.online ? ' [online]' : ' [offline]');
          btn.addEventListener('click', () => {
            const inp = $('field-COMMA_DONGLE_ID');
            if (inp) inp.value = d.dongle_id;
            showBanner('Selected Dongle ID ' + d.dongle_id + '. Click Save Configuration to apply.', 'info');
          });
          picker.appendChild(btn);
        }
        picker.style.display = 'flex';
      } catch (e) {
        if (showIfEmpty) showBanner('Failed to fetch devices: ' + e.message, 'err');
      }
    }

    $('btn-konik-login').addEventListener('click', async () => {
      try {
        const resp = await fetch('/api/konik-oauth-url?host=' + encodeURIComponent(window.location.host));
        const data = await resp.json();
        if (!resp.ok || !data.ok || !data.url) {
          showBanner(data.error || 'Failed to build Konik OAuth URL.', 'err');
          return;
        }
        window.location.href = data.url;
      } catch (e) {
        showBanner('Konik login error: ' + e.message, 'err');
      }
    });

    $('btn-fetch-devices').addEventListener('click', () => fetchPairedDevices(true));

    $('btn-restart-workers').addEventListener('click', async () => {
      try {
        const resp = await fetch('/api/restart', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: '{}' });
        const data = await resp.json();
        showBanner(data.message || 'Done.', data.ok ? 'ok' : 'err');
        if (data.ok) {
          const stResp = await fetch('/api/status');
          if (stResp.ok) renderStatus(await stResp.json());
        }
      } catch (e) {
        showBanner('Restart error: ' + e.message, 'err');
      }
    });

    (async () => {
      try {
        const params = new URLSearchParams(window.location.search);
        const oauthOk = params.get('oauth_ok');
        const oauthErr = params.get('oauth_error');
        if (oauthOk || oauthErr) {
          window.history.replaceState({}, '', '/');
        }
        await loadAll();
        if (oauthOk === '1') {
          showBanner('Signed in with Konik! Fresh 90-day JWT saved and workers reloaded.', 'ok');
          await fetchPairedDevices(false);
        } else if (oauthErr) {
          showBanner('Konik sign-in failed: ' + oauthErr, 'err');
        }
      } catch (e) {
        showBanner('Failed to initialize UI: ' + e.message, 'err');
      }
    })();
  </script>
</body>
</html>
"""


if __name__ == '__main__':
    main()
