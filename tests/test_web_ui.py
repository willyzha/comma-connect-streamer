import base64
import json
import os
import signal
import stat
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import MagicMock, patch
import urllib.error
import urllib.request

SRC_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'src'))
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

import config_manager  # noqa: E402
import web_ui  # noqa: E402


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b'=').decode('ascii')


def make_jwt(exp: int, identity: str = 'alice', sig: str = 'sig-123_abc') -> str:
    header = _b64url(json.dumps({'alg': 'HS512', 'typ': 'JWT'}).encode('utf-8'))
    payload = _b64url(json.dumps({'identity': identity, 'exp': exp, 'iat': int(time.time())}).encode('utf-8'))
    return f'{header}.{payload}.{sig}'


class TestConfigManager(unittest.TestCase):
    def test_parse_env_file_quotes_comments_export_and_equals(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg = os.path.join(tmpdir, 'config.conf')
            with open(cfg, 'w', encoding='utf-8') as f:
                f.write(
                    "# Header comment\n"
                    "\n"
                    "COMMA_DONGLE_ID=abc123def4567890\n"
                    "export COMMA_JWT_KEY='tok=with=equals='\n"
                    'MQTT_DEVICE_NAME="Toyota #1"\n'
                    "# COMMENTED_OUT=ignored\n"
                )
            parsed = config_manager.parse_env_file(cfg)
            self.assertEqual(
                parsed,
                {
                    'COMMA_DONGLE_ID': 'abc123def4567890',
                    'COMMA_JWT_KEY': 'tok=with=equals=',
                    'MQTT_DEVICE_NAME': 'Toyota #1',
                },
            )

    def test_precedence_file_over_env_over_default_and_ignores_placeholders(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg = os.path.join(tmpdir, 'config.conf')
            with open(cfg, 'w', encoding='utf-8') as f:
                f.write(
                    "COMMA_DONGLE_ID=your_dongle_id_here\n"
                    "COMMA_API_URL=https://custom.konik.example\n"
                )
            with patch.dict(
                os.environ,
                {
                    'COMMA_DONGLE_ID': 'env_dongle_1234',
                    'COMMA_API_URL': 'https://api.commadotai.com',
                },
                clear=False,
            ):
                os.environ.pop('TIME_RANGE_DAYS', None)
                api_val, api_src = config_manager.get_config_with_source(
                    'COMMA_API_URL', 'https://api.konik.ai', config_path=cfg
                )
                dongle_val, dongle_src = config_manager.get_config_with_source(
                    'COMMA_DONGLE_ID', '', config_path=cfg
                )
                days_val, days_src = config_manager.get_config_with_source(
                    'TIME_RANGE_DAYS', 3, type=int, config_path=cfg
                )

            self.assertEqual((api_val, api_src), ('https://custom.konik.example', 'file'))
            self.assertEqual((dongle_val, dongle_src), ('env_dongle_1234', 'env'))
            self.assertEqual((days_val, days_src), (3, 'default'))

    def test_atomic_write_preserves_comments_and_custom_keys(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg = os.path.join(tmpdir, 'config.conf')
            with open(cfg, 'w', encoding='utf-8') as f:
                f.write(
                    "# Keep this header\n"
                    "CUSTOM_USER_VAR=preserve_me\n"
                    "# COMMA_API_URL=https://api.konik.ai\n"
                    "COMMA_ATHENA_URL=https://old.athena.local\n"
                )
            config_manager.write_config_file(
                cfg,
                {
                    'COMMA_API_URL': 'https://api.konik.ai',
                    'COMMA_ATHENA_URL': None,
                    'MQTT_DEVICE_NAME': 'My Car #1',
                },
            )
            mode = stat.S_IMODE(os.stat(cfg).st_mode)
            self.assertEqual(mode, 0o600)
            with open(cfg, 'r', encoding='utf-8') as f:
                content = f.read()
            self.assertIn('# Keep this header', content)
            self.assertIn('CUSTOM_USER_VAR=preserve_me', content)
            self.assertIn('# COMMA_ATHENA_URL=', content)
            self.assertIn('COMMA_API_URL=https://api.konik.ai', content)
            parsed = config_manager.parse_env_file(cfg)
            self.assertEqual(parsed['MQTT_DEVICE_NAME'], 'My Car #1')
            self.assertNotIn('COMMA_ATHENA_URL', parsed)

    def test_validate_updates_rejects_bad_inputs(self):
        normalized, errors = config_manager.validate_updates(
            {
                'UNKNOWN_KEY': 'foo',
                'COMMA_API_URL': 'ftp://bad.example',
                'COMMA_ATHENA_URL': 'not-a-url',
                'TIME_RANGE_DAYS': '0',
                'MQTT_PORT': 'abc',
                'MQTT_SPEED_UNIT': 'knots',
                'COMMA_DONGLE_ID': 'bad\nline',
                'COMMA_JWT_KEY': '',
            }
        )
        self.assertEqual(normalized, {})
        self.assertEqual(len(errors), 7)


class _NoRedirectErrorHandler(urllib.request.HTTPErrorProcessor):
    def http_response(self, request, response):
        return response

    https_response = http_response


class TestWebUiServer(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.cfg_path = os.path.join(self.tmpdir.name, 'config.conf')
        self.cache_path = os.path.join(self.tmpdir.name, 'jwt.cache')
        self.loc_path = os.path.join(self.tmpdir.name, 'last_location.json')
        self.pid_dir = os.path.join(self.tmpdir.name, 'pids')
        os.makedirs(self.pid_dir, exist_ok=True)

        now = int(time.time())
        self.initial_jwt = make_jwt(exp=now + 86400 * 45, identity='alice')
        with open(self.cfg_path, 'w', encoding='utf-8') as f:
            f.write(
                "COMMA_API_URL=https://api.konik.ai\n"
                "COMMA_DONGLE_ID=1234567890abcdef\n"
                f"COMMA_JWT_KEY={self.initial_jwt}\n"
                f"JWT_CACHE_PATH={self.cache_path}\n"
                "MQTT_PASSWORD=supersecretpw\n"
                "ENABLE_MQTT=True\n"
            )

        with open(self.loc_path, 'w', encoding='utf-8') as f:
            json.dump(
                {
                    'lat': 45.4215,
                    'lng': -75.6972,
                    'speed': 0,
                    'bearing': 180,
                    'source': 'last_route_parked',
                    'device_state': 'powered_off',
                    'ignition': False,
                    'battery_voltage': 12.6,
                    'time': 1700000000000,
                },
                f,
            )

        self.env_patcher = patch.dict(
            os.environ,
            {
                'MQTT_HOST': '192.168.1.50',
                'WEB_UI_PASSWORD': '',
            },
            clear=False,
        )
        self.env_patcher.start()
        for k in ('COMMA_API_URL', 'COMMA_DONGLE_ID', 'COMMA_JWT_KEY', 'JWT_CACHE_PATH', 'ENABLE_MQTT'):
            os.environ.pop(k, None)

        self.server = web_ui.create_server(
            host='127.0.0.1',
            port=0,
            config_path=self.cfg_path,
            pid_dir=self.pid_dir,
            location_cache_path=self.loc_path,
        )
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.opener = urllib.request.build_opener(_NoRedirectErrorHandler())

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)
        self.env_patcher.stop()
        self.tmpdir.cleanup()

    def _req(self, path: str, method: str = 'GET', body: dict | None = None, headers: dict | None = None):
        url = f'http://127.0.0.1:{self.port}{path}'
        data = json.dumps(body).encode('utf-8') if body is not None else None
        req_headers = dict(headers or {})
        if data is not None:
            req_headers.setdefault('Content-Type', 'application/json')
        req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
        resp = self.opener.open(req, timeout=5)
        raw = resp.read().decode('utf-8')
        return resp.status, dict(resp.headers), raw

    def test_index_html_has_no_polling_or_external_cdns_and_no_store_headers(self):
        status, headers, body = self._req('/')
        self.assertEqual(status, 200)
        self.assertEqual(headers.get('Cache-Control'), 'no-store')
        self.assertEqual(headers.get('X-Content-Type-Options'), 'nosniff')
        self.assertNotIn('setInterval', body)
        self.assertNotIn('<script src="http', body)
        self.assertNotIn('<link href="http', body)
        self.assertIn('/assets/icon-dark.svg', body)

    def test_assets_allowlist_and_traversal_blocked(self):
        status, headers, body = self._req('/assets/icon-dark.svg')
        self.assertEqual(status, 200)
        self.assertIn('<svg', body)
        self.assertIn('image/svg+xml', headers.get('Content-Type', ''))

        status_bad, _, _ = self._req('/assets/../src/web_ui.py')
        self.assertEqual(status_bad, 404)

    def test_get_config_masks_secrets_and_reports_sources(self):
        status, _, raw = self._req('/api/config')
        self.assertEqual(status, 200)
        data = json.loads(raw)
        by_key = {f['key']: f for f in data['fields']}

        self.assertEqual(by_key['COMMA_API_URL']['value'], 'https://api.konik.ai')
        self.assertEqual(by_key['COMMA_API_URL']['source'], 'file')
        self.assertEqual(by_key['MQTT_HOST']['value'], '192.168.1.50')
        self.assertEqual(by_key['MQTT_HOST']['source'], 'env')
        self.assertEqual(by_key['TIME_RANGE_DAYS']['source'], 'default')

        self.assertEqual(by_key['COMMA_JWT_KEY']['value'], '')
        self.assertTrue(by_key['COMMA_JWT_KEY']['has_value'])
        self.assertNotIn(self.initial_jwt, raw)
        self.assertNotIn('supersecretpw', raw)
        self.assertTrue(by_key['MQTT_PASSWORD']['has_value'])

    def test_get_status_reports_jwt_health_pids_and_location(self):
        with open(os.path.join(self.pid_dir, 'mediamtx.pid'), 'w', encoding='utf-8') as f:
            f.write(str(os.getpid()))
        with open(os.path.join(self.pid_dir, 'comma_mqtt.pid'), 'w', encoding='utf-8') as f:
            f.write('99999999')  # Non-existent PID -> running False

        status, _, raw = self._req('/api/status')
        self.assertEqual(status, 200)
        data = json.loads(raw)
        self.assertNotIn(self.initial_jwt, raw)
        self.assertEqual(data['api_url'], 'https://api.konik.ai')
        self.assertEqual(data['athena_url'], 'https://api.konik.ai/ws')
        self.assertTrue(data['jwt']['configured'])
        self.assertTrue(data['jwt']['valid'])
        self.assertFalse(data['jwt']['expired'])
        self.assertGreater(data['jwt']['days_remaining'], 40)
        self.assertTrue(data['services']['mediamtx']['running'])
        self.assertFalse(data['services']['mqtt']['running'])
        self.assertEqual(data['last_location']['lat'], 45.4215)

    def test_post_config_saves_preserves_secret_clears_cache_on_new_jwt_and_signals_reload(self):
        sup_pid_file = os.path.join(self.pid_dir, 'supervisor.pid')
        with open(sup_pid_file, 'w', encoding='utf-8') as f:
            f.write(str(os.getpid()))
        with open(self.cache_path, 'w', encoding='utf-8') as f:
            json.dump({'api_url': 'https://api.konik.ai', 'token': f'JWT {self.initial_jwt}'}, f)

        # 1. Invalid update rejected with 400
        bad_status, _, bad_raw = self._req(
            '/api/config', method='POST', body={'values': {'TIME_RANGE_DAYS': 9999}}
        )
        self.assertEqual(bad_status, 400)
        self.assertFalse(json.loads(bad_raw)['ok'])

        # 2. Blank secret preserves old secret; supervisor signaled via SIGUSR1
        with patch('web_ui.os.kill') as mock_kill:
            ok_status, _, ok_raw = self._req(
                '/api/config',
                method='POST',
                body={
                    'values': {
                        'TIME_RANGE_DAYS': 7,
                        'COMMA_JWT_KEY': '',
                        'MQTT_PASSWORD': '',
                    },
                    'restart': True,
                },
            )
        self.assertEqual(ok_status, 200)
        ok_data = json.loads(ok_raw)
        self.assertTrue(ok_data['ok'])
        self.assertTrue(ok_data['reloaded'])
        # First os.kill(pid, 0) checks liveness, second sends SIGUSR1
        self.assertEqual(mock_kill.call_args_list[-1].args, (os.getpid(), signal.SIGUSR1))
        parsed = config_manager.parse_env_file(self.cfg_path)
        self.assertEqual(parsed['TIME_RANGE_DAYS'], '7')
        self.assertEqual(parsed['COMMA_JWT_KEY'], self.initial_jwt)
        self.assertEqual(parsed['MQTT_PASSWORD'], 'supersecretpw')
        self.assertTrue(os.path.exists(self.cache_path))

        # 3. Updating COMMA_JWT_KEY deletes stale jwt.cache
        new_jwt = make_jwt(exp=int(time.time()) + 86400 * 89, identity='alice')
        ok2_status, _, _ = self._req(
            '/api/config',
            method='POST',
            body={'values': {'COMMA_JWT_KEY': new_jwt}, 'restart': False},
        )
        self.assertEqual(ok2_status, 200)
        self.assertFalse(os.path.exists(self.cache_path))
        self.assertEqual(config_manager.parse_env_file(self.cfg_path)['COMMA_JWT_KEY'], new_jwt)

    def test_post_test_connection_and_refresh_jwt(self):
        mock_conn_resp = MagicMock()
        mock_conn_resp.status_code = 200
        mock_conn_resp.content = b'{"ok":true}'
        mock_conn_resp.json.return_value = {
            'dongle_id': '1234567890abcdef',
            'alias': 'Civic StarPilot',
            'is_paired': True,
            'online': True,
            'last_athena_ping': int(time.time()) - 12,
        }

        with patch('web_ui.requests.get', return_value=mock_conn_resp) as mock_get:
            status, _, raw = self._req('/api/test-connection', method='POST', body={})
        self.assertEqual(status, 200)
        data = json.loads(raw)
        self.assertTrue(data['ok'])
        self.assertEqual(data['device_alias'], 'Civic StarPilot')
        self.assertNotIn(self.initial_jwt, raw)
        mock_get.assert_called_once()

        # Refresh JWT via mocked Konik /v2/user/token
        refreshed_jwt = make_jwt(exp=int(time.time()) + 86400 * 90, identity='alice')
        mock_refresh_resp = MagicMock()
        mock_refresh_resp.status_code = 200
        mock_refresh_resp.json.return_value = {'access_token': refreshed_jwt}

        with patch('comma_auth.requests.get', return_value=mock_refresh_resp) as mock_ref:
            r_status, _, r_raw = self._req('/api/refresh-jwt', method='POST', body={})
        self.assertEqual(r_status, 200)
        r_data = json.loads(r_raw)
        self.assertTrue(r_data['ok'])
        self.assertGreater(r_data['days_remaining'], 85)
        self.assertNotIn(refreshed_jwt, r_raw)
        mock_ref.assert_called_once()
        self.assertTrue(os.path.isfile(self.cache_path))

    def test_basic_auth_enforcement_when_password_set(self):
        config_manager.write_config_file(
            self.cfg_path, {'WEB_UI_USER': 'willy', 'WEB_UI_PASSWORD': 'secret-pass'}
        )

        # Unauthenticated requests rejected
        for path in ('/', '/api/status', '/api/config'):
            status, headers, _ = self._req(path)
            self.assertEqual(status, 401)
            self.assertIn('Basic', headers.get('WWW-Authenticate', ''))

        # Wrong password rejected
        bad_auth = base64.b64encode(b'willy:wrong').decode('ascii')
        status_bad, _, _ = self._req('/api/status', headers={'Authorization': f'Basic {bad_auth}'})
        self.assertEqual(status_bad, 401)

        # Valid Basic Auth accepted
        good_auth = base64.b64encode(b'willy:secret-pass').decode('ascii')
        status_ok, _, _ = self._req('/api/status', headers={'Authorization': f'Basic {good_auth}'})
        self.assertEqual(status_ok, 200)

    def test_konik_oauth_url_generation_and_validation(self):
        status, _, raw = self._req('/api/konik-oauth-url?host=192.168.1.10:8084')
        self.assertEqual(status, 200)
        data = json.loads(raw)
        self.assertTrue(data['ok'])
        self.assertIn('client_id=Ov23liy0AI1YCd15pypf', data['url'])
        self.assertIn('state=service%2C192.168.1.10%3A8084', data['url'])
        self.assertIn('redirect_uri=https%3A%2F%2Fapi.konik.ai%2Fv2%2Fauth%2Fh%2Fredirect%2F', data['url'])

        # Reject invalid hosts containing commas or slashes
        for bad_host in ('evil.com,foo', '192.168.1.10/path', 'bad@host'):
            b_status, _, _ = self._req(f'/api/konik-oauth-url?host={urllib.parse.quote(bad_host, safe="")}')
            self.assertEqual(b_status, 400)

    def test_konik_oauth_callback_success_saves_jwt_and_single_device(self):
        import http.client

        sup_pid_file = os.path.join(self.pid_dir, 'supervisor.pid')
        with open(sup_pid_file, 'w', encoding='utf-8') as f:
            f.write(str(os.getpid()))
        with open(self.cache_path, 'w', encoding='utf-8') as f:
            json.dump({'api_url': 'https://api.konik.ai', 'token': f'JWT {self.initial_jwt}'}, f)

        oauth_jwt = make_jwt(exp=int(time.time()) + 86400 * 90, identity='konik_user')
        mock_post_resp = MagicMock()
        mock_post_resp.status_code = 200
        mock_post_resp.content = b'{"access_token":"..."}'
        mock_post_resp.json.return_value = {'access_token': oauth_jwt}

        mock_dev_resp = MagicMock()
        mock_dev_resp.status_code = 200
        mock_dev_resp.json.return_value = [
            {
                'dongle_id': 'konik99887766554',
                'alias': 'StarPilot',
                'online': True,
                'is_paired': True,
                'device_type': 'tizi',
                'public_key': 'ssh-rsa SECRET_PUBKEY',
            }
        ]

        with (
            patch('web_ui.requests.post', return_value=mock_post_resp) as mock_post,
            patch('web_ui.requests.get', return_value=mock_dev_resp),
            patch('web_ui.os.kill') as mock_kill,
        ):
            conn = http.client.HTTPConnection('127.0.0.1', self.port, timeout=5)
            conn.request('GET', '/auth/?provider=h&code=testcode123')
            resp = conn.getresponse()
            body = resp.read().decode('utf-8')
            location = resp.getheader('Location')
            conn.close()

        self.assertEqual(resp.status, 302)
        self.assertEqual(location, '/?oauth_ok=1')
        self.assertNotIn(oauth_jwt, body)
        mock_post.assert_called_once_with(
            'https://api.konik.ai/v2/auth/',
            data={'code': 'testcode123', 'provider': 'h'},
            timeout=15,
        )
        self.assertEqual(mock_kill.call_args_list[-1].args, (os.getpid(), signal.SIGUSR1))
        self.assertFalse(os.path.exists(self.cache_path))

        parsed = config_manager.parse_env_file(self.cfg_path)
        self.assertEqual(parsed['COMMA_JWT_KEY'], oauth_jwt)
        self.assertEqual(parsed['COMMA_DONGLE_ID'], 'konik99887766554')

    def test_konik_oauth_callback_failure_leaves_config_untouched(self):
        import http.client

        with open(self.cfg_path, 'r', encoding='utf-8') as f:
            before_cfg = f.read()

        mock_post_resp = MagicMock()
        mock_post_resp.status_code = 401
        mock_post_resp.content = b'unauthorized'

        with patch('web_ui.requests.post', return_value=mock_post_resp):
            conn = http.client.HTTPConnection('127.0.0.1', self.port, timeout=5)
            conn.request('GET', '/auth/?provider=h&code=badcode')
            resp = conn.getresponse()
            resp.read()
            location = resp.getheader('Location')
            conn.close()

        self.assertEqual(resp.status, 302)
        self.assertTrue(location.startswith('/?oauth_error='))
        self.assertNotIn('badcode', location)
        with open(self.cfg_path, 'r', encoding='utf-8') as f:
            self.assertEqual(f.read(), before_cfg)

    def test_get_devices_returns_sanitized_list(self):
        mock_dev_resp = MagicMock()
        mock_dev_resp.status_code = 200
        mock_dev_resp.json.return_value = [
            {
                'dongle_id': 'konik11223344556',
                'alias': 'Civic',
                'online': True,
                'is_paired': True,
                'device_type': 'tizi',
                'public_key': 'SHOULD_NOT_LEAK',
            }
        ]

        with patch('web_ui.requests.get', return_value=mock_dev_resp) as mock_get:
            status, _, raw = self._req('/api/devices')

        self.assertEqual(status, 200)
        data = json.loads(raw)
        self.assertTrue(data['ok'])
        self.assertEqual(
            data['devices'],
            [
                {
                    'dongle_id': 'konik11223344556',
                    'alias': 'Civic',
                    'online': True,
                    'is_paired': True,
                    'device_type': 'tizi',
                }
            ],
        )
        self.assertNotIn('SHOULD_NOT_LEAK', raw)
        self.assertNotIn(self.initial_jwt, raw)
        mock_get.assert_called_once_with(
            'https://api.konik.ai/v1/me/devices',
            headers={'Authorization': f'JWT {self.initial_jwt}'},
            timeout=10,
        )


if __name__ == '__main__':
    unittest.main()
