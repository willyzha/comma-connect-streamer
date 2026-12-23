import base64
import importlib
import json
import os
import sqlite3
import stat
import sys
import tempfile
import time
import types
import unittest
from unittest.mock import MagicMock, patch

SRC_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'src'))
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

# Provide lightweight stubs only if optional Docker runtime packages are absent on the test host
if 'dotenv' not in sys.modules:
    try:
        import dotenv  # noqa: F401
    except ImportError:
        dotenv_stub = types.ModuleType('dotenv')
        dotenv_stub.load_dotenv = lambda *args, **kwargs: False
        dotenv_stub.dotenv_values = lambda *args, **kwargs: {}
        sys.modules['dotenv'] = dotenv_stub

if 'timezonefinder' not in sys.modules:
    try:
        import timezonefinder  # noqa: F401
    except ImportError:
        tf_stub = types.ModuleType('timezonefinder')

        class _StubTimezoneFinder:
            def timezone_at(self, lng=None, lat=None):
                return 'America/Toronto'

        tf_stub.TimezoneFinder = _StubTimezoneFinder
        sys.modules['timezonefinder'] = tf_stub

import comma_auth  # noqa: E402
import comma_api  # noqa: E402
import comma_download  # noqa: E402


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b'=').decode('ascii')


def make_jwt(exp: int, identity: str = 'user_123', extra_payload: dict | None = None, sig: str = 'sig-a_b') -> str:
    header = _b64url(json.dumps({'alg': 'HS512', 'typ': 'JWT'}).encode('utf-8'))
    payload_dict = {'identity': identity, 'exp': exp, 'iat': int(time.time())}
    if extra_payload:
        payload_dict.update(extra_payload)
    payload = _b64url(json.dumps(payload_dict).encode('utf-8'))
    return f'{header}.{payload}.{sig}'


class TestCommaAuthKonik(unittest.TestCase):
    def test_base64url_decode_expiry_and_identity(self):
        exp = int(time.time()) + 86400 * 60
        # Include characters that produce '-' and '_' under base64url encoding
        raw_jwt = make_jwt(exp=exp, identity='u?>>??_test-id', extra_payload={'note': '???>>>~~~'})
        auth = comma_auth.CommaAuth(jwt_key=raw_jwt, cache_path=None)

        self.assertEqual(auth.get_token_expiry(raw_jwt), float(exp))
        self.assertEqual(auth.get_token_identity(f'JWT {raw_jwt}'), 'u?>>??_test-id')
        self.assertFalse(auth.is_token_expired(auth._jwt_key, buffer_seconds=86400 * 30))

    def test_newer_exp_precedence_between_env_and_cache(self):
        now = int(time.time())
        older_jwt = make_jwt(exp=now + 86400 * 20, identity='alice')
        newer_jwt = make_jwt(exp=now + 86400 * 80, identity='alice')

        with tempfile.TemporaryDirectory() as tmpdir:
            cache_file = os.path.join(tmpdir, 'jwt.cache')
            # Case 1: Cache is newer than env -> prefer cache
            with open(cache_file, 'w', encoding='utf-8') as f:
                json.dump({'api_url': 'https://api.konik.ai', 'token': f'JWT {newer_jwt}'}, f)

            auth = comma_auth.CommaAuth(jwt_key=older_jwt, cache_path=cache_file, api_url='https://api.konik.ai')
            self.assertEqual(auth._jwt_key, f'JWT {newer_jwt}')

            # Case 2: Env is newer than cache -> prefer env
            even_newer = make_jwt(exp=now + 86400 * 90, identity='alice')
            auth2 = comma_auth.CommaAuth(jwt_key=even_newer, cache_path=cache_file, api_url='https://api.konik.ai')
            self.assertEqual(auth2._jwt_key, f'JWT {even_newer}')

    def test_cache_ignored_on_api_url_or_identity_change(self):
        now = int(time.time())
        env_jwt = make_jwt(exp=now + 86400 * 10, identity='alice')
        newer_cache_jwt = make_jwt(exp=now + 86400 * 80, identity='alice')

        with tempfile.TemporaryDirectory() as tmpdir:
            cache_file = os.path.join(tmpdir, 'jwt.cache')
            # Different api_url in cache -> ignore cache
            with open(cache_file, 'w', encoding='utf-8') as f:
                json.dump({'api_url': 'https://api.commadotai.com', 'token': f'JWT {newer_cache_jwt}'}, f)

            auth = comma_auth.CommaAuth(jwt_key=env_jwt, cache_path=cache_file, api_url='https://api.konik.ai')
            self.assertEqual(auth._jwt_key, f'JWT {env_jwt}')

            # Different identity in cache -> prefer env
            bob_jwt = make_jwt(exp=now + 86400 * 80, identity='bob')
            with open(cache_file, 'w', encoding='utf-8') as f:
                json.dump({'api_url': 'https://api.konik.ai', 'token': f'JWT {bob_jwt}'}, f)

            auth2 = comma_auth.CommaAuth(jwt_key=env_jwt, cache_path=cache_file, api_url='https://api.konik.ai')
            self.assertEqual(auth2._jwt_key, f'JWT {env_jwt}')

    def test_legacy_plaintext_cache_backward_compatibility(self):
        now = int(time.time())
        legacy_jwt = make_jwt(exp=now + 86400 * 75, identity='alice')

        with tempfile.TemporaryDirectory() as tmpdir:
            cache_file = os.path.join(tmpdir, 'jwt.cache')
            with open(cache_file, 'w', encoding='utf-8') as f:
                f.write(f'JWT {legacy_jwt}\n')

            auth = comma_auth.CommaAuth(jwt_key=None, cache_path=cache_file, api_url='https://api.konik.ai')
            self.assertEqual(auth._jwt_key, f'JWT {legacy_jwt}')

    def test_proactive_konik_refresh_and_atomic_0600_cache(self):
        now = int(time.time())
        near_expiry_jwt = make_jwt(exp=now + 86400 * 10, identity='alice')
        refreshed_jwt = make_jwt(exp=now + 86400 * 90, identity='alice')

        with tempfile.TemporaryDirectory() as tmpdir:
            cache_file = os.path.join(tmpdir, 'jwt.cache')
            auth = comma_auth.CommaAuth(
                jwt_key=near_expiry_jwt,
                cache_path=cache_file,
                api_url='https://api.konik.ai',
                refresh_threshold_days=30,
            )

            mock_resp = MagicMock()
            mock_resp.status_code = 200
            mock_resp.json.return_value = {'access_token': refreshed_jwt}

            with patch('comma_auth.requests.get', return_value=mock_resp) as mock_get:
                tok = auth.token

            mock_get.assert_called_once_with(
                'https://api.konik.ai/v2/user/token',
                headers={'Authorization': f'JWT {near_expiry_jwt}'},
                timeout=15,
            )
            self.assertEqual(tok, f'JWT {refreshed_jwt}')
            self.assertTrue(os.path.exists(cache_file))
            mode = stat.S_IMODE(os.stat(cache_file).st_mode)
            self.assertEqual(mode, 0o600)
            with open(cache_file, 'r', encoding='utf-8') as f:
                saved = json.load(f)
            self.assertEqual(saved['api_url'], 'https://api.konik.ai')
            self.assertEqual(saved['token'], f'JWT {refreshed_jwt}')

    def test_no_refresh_when_above_threshold(self):
        now = int(time.time())
        fresh_jwt = make_jwt(exp=now + 86400 * 60, identity='alice')

        with tempfile.TemporaryDirectory() as tmpdir:
            cache_file = os.path.join(tmpdir, 'jwt.cache')
            auth = comma_auth.CommaAuth(
                jwt_key=fresh_jwt,
                cache_path=cache_file,
                api_url='https://api.konik.ai',
                refresh_threshold_days=30,
            )
            with patch('comma_auth.requests.get') as mock_get:
                tok = auth.token
            mock_get.assert_not_called()
            self.assertEqual(tok, f'JWT {fresh_jwt}')

    def test_multiprocess_cache_sync_avoids_duplicate_refresh(self):
        now = int(time.time())
        near_expiry_jwt = make_jwt(exp=now + 86400 * 10, identity='alice')
        sibling_jwt = make_jwt(exp=now + 86400 * 90, identity='alice')

        with tempfile.TemporaryDirectory() as tmpdir:
            cache_file = os.path.join(tmpdir, 'jwt.cache')
            auth = comma_auth.CommaAuth(
                jwt_key=near_expiry_jwt,
                cache_path=cache_file,
                api_url='https://api.konik.ai',
                refresh_threshold_days=30,
            )
            # Simulate sibling process writing refreshed token to shared cache
            with open(cache_file, 'w', encoding='utf-8') as f:
                json.dump({'api_url': 'https://api.konik.ai', 'token': f'JWT {sibling_jwt}'}, f)

            with patch('comma_auth.requests.get') as mock_get:
                tok = auth.token

            mock_get.assert_not_called()
            self.assertEqual(tok, f'JWT {sibling_jwt}')

    def test_failure_cooldown_skips_repeat_refresh(self):
        now = int(time.time())
        near_expiry_jwt = make_jwt(exp=now + 86400 * 10, identity='alice')

        with tempfile.TemporaryDirectory() as tmpdir:
            cache_file = os.path.join(tmpdir, 'jwt.cache')
            auth = comma_auth.CommaAuth(
                jwt_key=near_expiry_jwt,
                cache_path=cache_file,
                api_url='https://api.konik.ai',
                refresh_threshold_days=30,
                refresh_cooldown_seconds=3600,
            )
            mock_resp = MagicMock()
            mock_resp.status_code = 503

            with patch('comma_auth.requests.get', return_value=mock_resp) as mock_get:
                tok1 = auth.token
                tok2 = auth.token

            self.assertEqual(mock_get.call_count, 1)
            self.assertEqual(tok1, f'JWT {near_expiry_jwt}')
            self.assertEqual(tok2, f'JWT {near_expiry_jwt}')

    def test_comma_connect_mode_defaults_auto_refresh_false(self):
        now = int(time.time())
        near_expiry_jwt = make_jwt(exp=now + 86400 * 10, identity='alice')

        auth = comma_auth.CommaAuth(
            jwt_key=near_expiry_jwt,
            cache_path=None,
            api_url='https://api.commadotai.com',
        )
        self.assertFalse(auth.auto_refresh)
        with patch('comma_auth.requests.get') as mock_get:
            tok = auth.token
        mock_get.assert_not_called()
        self.assertEqual(tok, f'JWT {near_expiry_jwt}')

    def test_handle_401_adopts_sibling_cache_and_never_runs_playwright_on_konik(self):
        now = int(time.time())
        stale_jwt = make_jwt(exp=now + 86400 * 10, identity='alice')
        sibling_jwt = make_jwt(exp=now + 86400 * 90, identity='alice')

        with tempfile.TemporaryDirectory() as tmpdir:
            cache_file = os.path.join(tmpdir, 'jwt.cache')
            auth = comma_auth.CommaAuth(
                jwt_key=stale_jwt,
                github_user='ghuser',
                github_pass='ghpass',
                cache_path=cache_file,
                api_url='https://api.konik.ai',
            )
            with patch('comma_auth.get_jwt_via_playwright') as mock_pw:
                self.assertFalse(auth.handle_401())
            mock_pw.assert_not_called()

            # Now write fresher sibling token into cache -> handle_401 recovers True
            with open(cache_file, 'w', encoding='utf-8') as f:
                json.dump({'api_url': 'https://api.konik.ai', 'token': f'JWT {sibling_jwt}'}, f)
            with patch('comma_auth.get_jwt_via_playwright') as mock_pw:
                self.assertTrue(auth.handle_401())
            mock_pw.assert_not_called()
            self.assertEqual(auth._jwt_key, f'JWT {sibling_jwt}')


class TestCommaApiAndDownloadKonik(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.cache_file = os.path.join(self.tmpdir.name, 'jwt.cache')
        self.loc_file = os.path.join(self.tmpdir.name, 'last_location.json')
        self.db_file = os.path.join(self.tmpdir.name, 'comma_downloads.db')
        now = int(time.time())
        self.valid_jwt = make_jwt(exp=now + 86400 * 60, identity='alice')

        self.env_patcher = patch.dict(
            os.environ,
            {
                'COMMA_DONGLE_ID': '1234567890abcdef',
                'COMMA_JWT_KEY': self.valid_jwt,
                'JWT_CACHE_PATH': self.cache_file,
                'DATABASE_PATH': self.db_file,
            },
            clear=False,
        )
        self.env_patcher.start()
        os.environ.pop('COMMA_API_URL', None)
        os.environ.pop('COMMA_ATHENA_URL', None)
        os.environ.pop('JWT_AUTO_REFRESH', None)

        importlib.reload(comma_api)
        importlib.reload(comma_download)

    def tearDown(self):
        self.env_patcher.stop()
        self.tmpdir.cleanup()

    def test_default_urls_and_derive_athena_url(self):
        self.assertEqual(comma_api.API_BASE_URL, 'https://api.konik.ai')
        self.assertEqual(comma_api.ATHENA_BASE_URL, 'https://api.konik.ai/ws')
        self.assertEqual(comma_api.derive_athena_url('https://api.commadotai.com'), 'https://athena.comma.ai')
        self.assertEqual(comma_api.derive_athena_url('https://api.konik.ai/'), 'https://api.konik.ai/ws')

    def test_get_device_location_driving_on_konik_uses_athena_even_when_prime_true(self):
        mock_device_info = {
            'dongle_id': '1234567890abcdef',
            'last_athena_ping': int(time.time()) - 5,
            'prime': True,
        }

        post_calls = []

        def fake_post(url, headers=None, json=None, timeout=None):
            post_calls.append((url, json['params']['service']))
            resp = MagicMock()
            resp.status_code = 200
            svc = json['params']['service']
            if svc == 'deviceState':
                resp.json.return_value = {'result': {'deviceState': {'started': True}}}
            elif svc == 'pandaStates':
                resp.json.return_value = {'result': {'pandaStates': [{'voltage': 14200, 'ignitionLine': True}]}}
            elif svc == 'gpsLocation':
                resp.json.return_value = {
                    'result': {
                        'gpsLocation': {
                            'latitude': 45.4215,
                            'longitude': -75.6972,
                            'speed': 15.5,
                            'bearingDeg': 92.4,
                            'altitude': 70,
                            'horizontalAccuracy': 4,
                            'unixTimestampMillis': 1700000000000,
                        }
                    }
                }
            return resp

        api_get_urls = []

        def fake_make_api_request(url, raise_errors=True):
            api_get_urls.append(url)
            if url.endswith('/v1.1/devices/1234567890abcdef/'):
                return mock_device_info
            return None

        with (
            patch.object(comma_api, 'make_api_request', side_effect=fake_make_api_request),
            patch.object(comma_api.api_session, 'post', side_effect=fake_post),
            patch.object(comma_api, 'get_location_cache_file', return_value=self.loc_file),
        ):
            loc = comma_api.get_device_location()

        self.assertIsNotNone(loc)
        self.assertEqual(loc['source'], 'athena_live')
        self.assertEqual(loc['lat'], 45.4215)
        self.assertEqual(loc['battery_voltage'], 14.2)
        self.assertIn('https://api.konik.ai/v1.1/devices/1234567890abcdef/', api_get_urls)
        self.assertNotIn('https://api.konik.ai/v1/devices/1234567890abcdef/location', api_get_urls)
        self.assertEqual(
            post_calls,
            [
                ('https://api.konik.ai/ws/1234567890abcdef', 'deviceState'),
                ('https://api.konik.ai/ws/1234567890abcdef', 'pandaStates'),
                ('https://api.konik.ai/ws/1234567890abcdef', 'gpsLocation'),
            ],
        )

    def test_get_device_location_parked_and_metadata_accur_fallback(self):
        # 1. Parked route fallback
        routes_payload = [
            {
                'fullname': '1234567890abcdef|00000001--abc123',
                'start_lat': 45.40,
                'start_lng': -75.70,
                'end_lat': 45.42,
                'end_lng': -75.69,
                'end_time_utc_millis': 1700000123000,
            }
        ]

        def fake_req_routes(url, raise_errors=True):
            if url == 'https://api.konik.ai/v1.1/devices/1234567890abcdef/':
                return {'dongle_id': '1234567890abcdef', 'last_athena_ping': 0}
            if url == 'https://api.konik.ai/v1/devices/1234567890abcdef/routes':
                return routes_payload
            return None

        with (
            patch.object(comma_api, 'make_api_request', side_effect=fake_req_routes),
            patch.object(comma_api, 'get_location_cache_file', return_value=self.loc_file),
        ):
            loc = comma_api.get_device_location()

        self.assertEqual(loc['source'], 'last_route_parked')
        self.assertEqual(loc['lat'], 45.42)
        self.assertEqual(loc['time'], 1700000123000)

        # 2. Metadata fallback with Konik's `last_gps_accur` key
        def fake_req_metadata(url, raise_errors=True):
            if url == 'https://api.konik.ai/v1.1/devices/1234567890abcdef/':
                return {
                    'dongle_id': '1234567890abcdef',
                    'last_athena_ping': 0,
                    'last_gps_lat': 45.5,
                    'last_gps_lng': -75.6,
                    'last_gps_accur': 7.5,
                    'last_gps_time': 1700000500000,
                }
            if url == 'https://api.konik.ai/v1/devices/1234567890abcdef/routes':
                return []
            return None

        with (
            patch.object(comma_api, 'make_api_request', side_effect=fake_req_metadata),
            patch.object(comma_api, 'get_location_cache_file', return_value=self.loc_file),
        ):
            loc_meta = comma_api.get_device_location()

        self.assertEqual(loc_meta['source'], 'device_cached')
        self.assertEqual(loc_meta['accuracy'], 7.5)

    def test_get_segment_download_urls_supports_konik_and_comma_formats(self):
        konik_url = 'https://api.konik.ai/connectdata/1234567890abcdef/0000008c--8a84371aea/12/qcamera.ts?sig=xyz'
        comma_url = 'https://commadata2.blob.core.windows.net/commadata2/1234567890abcdef/route/0000008c--8a84371aea--7--qcamera.ts?sig=abc'

        with patch.object(
            comma_download,
            'make_api_request',
            return_value={'qcameras': [konik_url, comma_url]},
        ) as mock_req:
            urls = comma_download.GetSegmentDownloadUrls('1234567890abcdef|0000008c--8a84371aea')

        mock_req.assert_called_once_with(
            'https://api.konik.ai/v1/route/1234567890abcdef|0000008c--8a84371aea/files'
        )
        self.assertEqual(urls, {12: konik_url, 7: comma_url})

    def test_get_segments_contiguous_and_sparse_segment_numbers(self):
        db = comma_download.CommaDatabase()
        db.create()
        try:
            routes_payload = [
                {
                    'fullname': '1234567890abcdef|0000008c--8a84371aea',
                    'start_lat': 45.42,
                    'start_lng': -75.69,
                    'segment_numbers': [2, 5],
                    'segment_start_times': [1700000120000, 1700000300000],
                    'segment_end_times': [1700000180000, 1700000360000],
                }
            ]
            files_payload = {
                'qcameras': [
                    'https://api.konik.ai/connectdata/1234567890abcdef/0000008c--8a84371aea/2/qcamera.ts?sig=s2',
                    'https://api.konik.ai/connectdata/1234567890abcdef/0000008c--8a84371aea/5/qcamera.ts?sig=s5',
                ]
            }

            called_urls = []

            def fake_req(url, raise_errors=True):
                called_urls.append(url)
                if '/routes_segments?' in url:
                    return routes_payload
                if url.endswith('/files'):
                    return files_payload
                return {}

            with patch.object(comma_download, 'make_api_request', side_effect=fake_req):
                from datetime import datetime, timezone

                segments = comma_download.GetSegments(
                    start_time=datetime.fromtimestamp(1700000000, tz=timezone.utc),
                    end_time=datetime.fromtimestamp(1700000500, tz=timezone.utc),
                    db_instance=db,
                )

            self.assertTrue(
                called_urls[0].startswith(
                    'https://api.konik.ai/v1/devices/1234567890abcdef/routes_segments?'
                )
            )
            self.assertEqual([s.segment_num for s in segments], [2, 5])
            self.assertEqual(segments[0].start_time, 1700000120000)
            self.assertEqual(segments[1].start_time, 1700000300000)
            self.assertTrue(segments[1].download_url.endswith('/5/qcamera.ts?sig=s5'))
        finally:
            db.close()

    def test_write_text_video_uses_single_pass_h264(self):
        seg = comma_download.Segment(
            route_name='1234567890abcdef|0000008c--8a84371aea',
            segment_num=3,
            start_time=1700000000000,
            end_time=1700000060000,
            download_url='https://api.konik.ai/connectdata/x/y/3/qcamera.ts',
        )

        # Case 1: UPSCALE_VIDEO=True (default 2x Lanczos + deblock + hqdn3d + CAS + 2x font size)
        with (
            patch.object(comma_download, 'UPSCALE_VIDEO', True),
            patch.object(comma_download, 'UPSCALE_SHARPEN_STRENGTH', '0.5'),
            patch.object(comma_download, 'WRITE_TIMESTAMPS', True),
            patch.object(comma_download, 'FONT_SIZE', 12),
            patch('comma_download.subprocess.call', return_value=0) as mock_call,
        ):
            comma_download.WriteTextVideo('/tmp/in.ts', '/tmp/out.ts', '2026-12-19 10\\:00 AM', seg)

        mock_call.assert_called_once()
        cmd = mock_call.call_args[0][0]
        joined = ' '.join(cmd)
        self.assertIn('deblock=filter=weak:block=4', joined)
        self.assertIn('hqdn3d=1.5:1.5:4:4', joined)
        self.assertIn('scale=1052:660:flags=lanczos', joined)
        self.assertIn('cas=0.5', joined)
        self.assertIn('fontsize=24', joined)
        self.assertIn('-c:v libx264', joined)
        self.assertIn('-preset fast', joined)
        self.assertIn('-crf 14', joined)
        self.assertIn('repeat-headers=1:scenecut=0:deblock=-1,-1:aq-mode=2', joined)
        self.assertIn('-bf 0', joined)
        self.assertIn('-pix_fmt yuv420p', joined)
        self.assertIn('-f mpegts', joined)
        self.assertNotIn('mpeg2video', joined)
        self.assertNotIn('yuv422p', joined)

        # Case 2: UPSCALE_VIDEO=False (native 526x330, original font size 12, no cas)
        with (
            patch.object(comma_download, 'UPSCALE_VIDEO', False),
            patch.object(comma_download, 'WRITE_TIMESTAMPS', True),
            patch.object(comma_download, 'FONT_SIZE', 12),
            patch('comma_download.subprocess.call', return_value=0) as mock_call_off,
        ):
            comma_download.WriteTextVideo('/tmp/in.ts', '/tmp/out.ts', '2026-12-19 10\\:00 AM', seg)

        joined_off = ' '.join(mock_call_off.call_args[0][0])
        self.assertNotIn('scale=1052:660', joined_off)
        self.assertNotIn('cas=', joined_off)
        self.assertIn('fontsize=12', joined_off)

    def test_prepare_upscaled_asset(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            src = os.path.join(tmpdir, 'loading.ts')
            dst = os.path.join(tmpdir, 'loading_2x.ts')
            with open(src, 'wb') as f:
                f.write(b'dummy')

            # When disabled, returns original path without calling ffmpeg
            with (
                patch.object(comma_download, 'UPSCALE_VIDEO', False),
                patch('comma_download.subprocess.call') as mock_call_off,
            ):
                res_off = comma_download.prepare_upscaled_asset(src, dst)
            self.assertEqual(res_off, src)
            mock_call_off.assert_not_called()

            # When enabled, invokes ffmpeg scale to 1052x660 and returns dst when created
            def fake_ffmpeg(cmd, **kwargs):
                with open(dst, 'wb') as f:
                    f.write(b'scaled')
                return 0

            with (
                patch.object(comma_download, 'UPSCALE_VIDEO', True),
                patch('comma_download.subprocess.call', side_effect=fake_ffmpeg) as mock_call_on,
            ):
                res_on = comma_download.prepare_upscaled_asset(src, dst)
            self.assertEqual(res_on, dst)
            joined = ' '.join(mock_call_on.call_args[0][0])
            self.assertIn('scale=1052:660:flags=lanczos', joined)
            self.assertIn('-c:v libx264', joined)

    def test_dewarp_fisheye_filters_and_validation(self):
        import config_manager

        seg = comma_download.Segment(
            route_name='1234567890abcdef|0000008c--8a84371aea',
            segment_num=4,
            start_time=1700000000000,
            end_time=1700000060000,
            download_url='https://api.konik.ai/connectdata/x/y/4/qcamera.ts',
        )

        # Case 1: DEWARP_FISHEYE=True + UPSCALE_VIDEO=True replaces redundant scale with v360 w=1052:h=660
        with (
            patch.object(comma_download, 'UPSCALE_VIDEO', True),
            patch.object(comma_download, 'UPSCALE_SHARPEN_STRENGTH', '0.5'),
            patch.object(comma_download, 'DEWARP_FISHEYE', True),
            patch.object(comma_download, 'DEWARP_FOV', '100'),
            patch.object(comma_download, 'WRITE_TIMESTAMPS', True),
            patch('comma_download.subprocess.call', return_value=0) as mock_call,
        ):
            comma_download.WriteTextVideo('/tmp/in.ts', '/tmp/out.ts', '2026-12-21 00\\:45 AM', seg)

        joined = ' '.join(mock_call.call_args[0][0])
        self.assertIn('v360=input=fisheye:output=flat:ih_fov=130:iv_fov=85:h_fov=100:v_fov=68:w=1052:h=660', joined)
        self.assertNotIn('scale=1052:660:flags=lanczos', joined)
        self.assertIn('cas=0.5', joined)

        # Case 2: UPSCALE_SHARPEN_STRENGTH='0.0' omits cas= cleanly; UPSCALE_VIDEO=False keeps native dims
        with (
            patch.object(comma_download, 'UPSCALE_VIDEO', True),
            patch.object(comma_download, 'UPSCALE_SHARPEN_STRENGTH', '0.0'),
            patch.object(comma_download, 'DEWARP_FISHEYE', True),
            patch.object(comma_download, 'DEWARP_FOV', 'invalid_fov'),
            patch('comma_download.subprocess.call', return_value=0) as mock_zero_cas,
        ):
            comma_download.WriteTextVideo('/tmp/in.ts', '/tmp/out.ts', '2026-12-21 00\\:45 AM', seg)

        joined_zero = ' '.join(mock_zero_cas.call_args[0][0])
        self.assertIn('h_fov=100:v_fov=68:w=1052:h=660', joined_zero)
        self.assertNotIn('cas=', joined_zero)

        with (
            patch.object(comma_download, 'UPSCALE_VIDEO', False),
            patch.object(comma_download, 'DEWARP_FISHEYE', True),
            patch.object(comma_download, 'DEWARP_FOV', '105'),
            patch('comma_download.subprocess.call', return_value=0) as mock_no_upscale,
        ):
            comma_download.WriteTextVideo('/tmp/in.ts', '/tmp/out.ts', '2026-12-21 00\\:45 AM', seg)

        joined_no_up = ' '.join(mock_no_upscale.call_args[0][0])
        self.assertIn('v360=input=fisheye:output=flat:ih_fov=130:iv_fov=85:h_fov=105:v_fov=71', joined_no_up)
        self.assertNotIn(':w=1052:h=660', joined_no_up)

        # Case 3: config_manager schema validation
        cleaned, errors = config_manager.validate_updates({
            'DEWARP_FISHEYE': 'true',
            'DEWARP_FOV': '105',
            'UPSCALE_SHARPEN_STRENGTH': '0.0',
        })
        self.assertEqual(errors, [])
        self.assertEqual(cleaned['DEWARP_FISHEYE'], 'True')
        self.assertEqual(cleaned['DEWARP_FOV'], '105')
        self.assertEqual(cleaned['UPSCALE_SHARPEN_STRENGTH'], '0.0')

        _, bad_errors = config_manager.validate_updates({'DEWARP_FOV': '180'})
        self.assertTrue(any('DEWARP_FOV' in e for e in bad_errors))

    def test_probe_video_resolution(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            sample = os.path.join(tmpdir, 'clip.ts')
            with open(sample, 'wb') as f:
                f.write(b'dummy')

            ok_1052 = MagicMock(returncode=0, stdout='1052x660\n')
            with patch('comma_download.subprocess.run', return_value=ok_1052) as mock_run:
                self.assertEqual(comma_download.probe_video_resolution(sample), (1052, 660))
            self.assertIn('csv=p=0:s=x', mock_run.call_args[0][0])

            ok_526 = MagicMock(returncode=0, stdout='526x330\r\n')
            with patch('comma_download.subprocess.run', return_value=ok_526):
                self.assertEqual(comma_download.probe_video_resolution(sample), (526, 330))

            malformed = MagicMock(returncode=0, stdout='not_a_res\n')
            with patch('comma_download.subprocess.run', return_value=malformed):
                self.assertEqual(comma_download.probe_video_resolution(sample), (None, None))

            failed = MagicMock(returncode=1, stdout='')
            with patch('comma_download.subprocess.run', return_value=failed):
                self.assertEqual(comma_download.probe_video_resolution(sample), (None, None))

            with patch('comma_download.subprocess.run', side_effect=FileNotFoundError('ffprobe missing')):
                self.assertEqual(comma_download.probe_video_resolution(sample), (None, None))

            self.assertEqual(comma_download.probe_video_resolution(os.path.join(tmpdir, 'missing.ts')), (None, None))

    def test_dynamic_resolution_and_denoise_modes(self):
        import config_manager

        seg = comma_download.Segment(
            route_name='1234567890abcdef|0000008c--8a84371aea',
            segment_num=5,
            start_time=1700000000000,
            end_time=1700000060000,
            download_url='https://api.konik.ai/connectdata/x/y/5/qcamera.ts',
        )

        # auto + 1052x660: skip deblock, hqdn3d, and redundant scale; keep cas=0.5 & fontsize=24
        with (
            patch.object(comma_download, 'UPSCALE_VIDEO', True),
            patch.object(comma_download, 'VIDEO_DENOISE_MODE', 'auto'),
            patch.object(comma_download, 'UPSCALE_SHARPEN_STRENGTH', '0.5'),
            patch.object(comma_download, 'DEWARP_FISHEYE', False),
            patch.object(comma_download, 'WRITE_TIMESTAMPS', True),
            patch.object(comma_download, 'FONT_SIZE', 12),
            patch('comma_download.probe_video_resolution', return_value=(1052, 660)),
            patch('comma_download.subprocess.call', return_value=0) as mock_call,
        ):
            comma_download.WriteTextVideo('/tmp/in.ts', '/tmp/out.ts', '2026-12-22 02\\:40 AM', seg)
        joined = ' '.join(mock_call.call_args[0][0])
        self.assertNotIn('deblock=filter=', joined)
        self.assertNotIn('hqdn3d=', joined)
        self.assertNotIn('scale=1052:660', joined)
        self.assertIn('cas=0.5', joined)
        self.assertIn('fontsize=24', joined)

        # auto + 526x330 (StarPilot revert): enable deblock, hqdn3d, and upscale
        with (
            patch.object(comma_download, 'UPSCALE_VIDEO', True),
            patch.object(comma_download, 'VIDEO_DENOISE_MODE', 'auto'),
            patch.object(comma_download, 'UPSCALE_SHARPEN_STRENGTH', '0.5'),
            patch.object(comma_download, 'DEWARP_FISHEYE', False),
            patch.object(comma_download, 'WRITE_TIMESTAMPS', True),
            patch.object(comma_download, 'FONT_SIZE', 12),
            patch('comma_download.probe_video_resolution', return_value=(526, 330)),
            patch('comma_download.subprocess.call', return_value=0) as mock_call,
        ):
            comma_download.WriteTextVideo('/tmp/in.ts', '/tmp/out.ts', '2026-12-22 02\\:40 AM', seg)
        joined = ' '.join(mock_call.call_args[0][0])
        self.assertIn('deblock=filter=weak:block=4', joined)
        self.assertIn('hqdn3d=1.5:1.5:4:4', joined)
        self.assertIn('scale=1052:660:flags=lanczos', joined)
        self.assertIn('cas=0.5', joined)
        self.assertIn('fontsize=24', joined)

        # auto + 1280x800 (larger than 1052x660 target): skip denoise and never downscale
        with (
            patch.object(comma_download, 'UPSCALE_VIDEO', True),
            patch.object(comma_download, 'UPSCALE_WIDTH', 1052),
            patch.object(comma_download, 'UPSCALE_HEIGHT', 660),
            patch.object(comma_download, 'VIDEO_DENOISE_MODE', 'auto'),
            patch.object(comma_download, 'UPSCALE_SHARPEN_STRENGTH', '0.5'),
            patch.object(comma_download, 'DEWARP_FISHEYE', False),
            patch('comma_download.probe_video_resolution', return_value=(1280, 800)),
            patch('comma_download.subprocess.call', return_value=0) as mock_call,
        ):
            comma_download.WriteTextVideo('/tmp/in.ts', '/tmp/out.ts', '2026-12-22 02\\:40 AM', seg)
        joined = ' '.join(mock_call.call_args[0][0])
        self.assertNotIn('deblock=filter=', joined)
        self.assertNotIn('hqdn3d=', joined)
        self.assertNotIn('scale=1052:660', joined)

        # auto + 1536x960 input with 1052x660 target: never downscale, skip denoise, scale font to 36
        with (
            patch.object(comma_download, 'UPSCALE_VIDEO', True),
            patch.object(comma_download, 'UPSCALE_WIDTH', 1052),
            patch.object(comma_download, 'UPSCALE_HEIGHT', 660),
            patch.object(comma_download, 'VIDEO_DENOISE_MODE', 'auto'),
            patch.object(comma_download, 'UPSCALE_SHARPEN_STRENGTH', '0.5'),
            patch.object(comma_download, 'DEWARP_FISHEYE', False),
            patch.object(comma_download, 'WRITE_TIMESTAMPS', True),
            patch.object(comma_download, 'FONT_SIZE', 12),
            patch('comma_download.probe_video_resolution', return_value=(1536, 960)),
            patch('comma_download.subprocess.call', return_value=0) as mock_call,
        ):
            comma_download.WriteTextVideo('/tmp/in.ts', '/tmp/out.ts', '2026-12-22 02\\:40 AM', seg)
        joined = ' '.join(mock_call.call_args[0][0])
        self.assertNotIn('deblock=filter=', joined)
        self.assertNotIn('hqdn3d=', joined)
        self.assertNotIn('scale=', joined)
        self.assertIn('fontsize=36', joined)

        # auto + 1536x960 input with 1536x960 target: native pass-through, skip denoise, fontsize=36
        with (
            patch.object(comma_download, 'UPSCALE_VIDEO', True),
            patch.object(comma_download, 'UPSCALE_WIDTH', 1536),
            patch.object(comma_download, 'UPSCALE_HEIGHT', 960),
            patch.object(comma_download, 'VIDEO_DENOISE_MODE', 'auto'),
            patch.object(comma_download, 'UPSCALE_SHARPEN_STRENGTH', '0.5'),
            patch.object(comma_download, 'DEWARP_FISHEYE', False),
            patch.object(comma_download, 'WRITE_TIMESTAMPS', True),
            patch.object(comma_download, 'FONT_SIZE', 12),
            patch('comma_download.probe_video_resolution', return_value=(1536, 960)),
            patch('comma_download.subprocess.call', return_value=0) as mock_call,
        ):
            comma_download.WriteTextVideo('/tmp/in.ts', '/tmp/out.ts', '2026-12-22 02\\:40 AM', seg)
        joined = ' '.join(mock_call.call_args[0][0])
        self.assertNotIn('deblock=filter=', joined)
        self.assertNotIn('hqdn3d=', joined)
        self.assertNotIn('scale=', joined)
        self.assertIn('fontsize=36', joined)

        # auto + 526x330 input with 1536x960 target: upscale to 1536x960 with denoise enabled
        with (
            patch.object(comma_download, 'UPSCALE_VIDEO', True),
            patch.object(comma_download, 'UPSCALE_WIDTH', 1536),
            patch.object(comma_download, 'UPSCALE_HEIGHT', 960),
            patch.object(comma_download, 'VIDEO_DENOISE_MODE', 'auto'),
            patch.object(comma_download, 'UPSCALE_SHARPEN_STRENGTH', '0.5'),
            patch.object(comma_download, 'DEWARP_FISHEYE', False),
            patch.object(comma_download, 'WRITE_TIMESTAMPS', True),
            patch.object(comma_download, 'FONT_SIZE', 12),
            patch('comma_download.probe_video_resolution', return_value=(526, 330)),
            patch('comma_download.subprocess.call', return_value=0) as mock_call,
        ):
            comma_download.WriteTextVideo('/tmp/in.ts', '/tmp/out.ts', '2026-12-22 02\\:40 AM', seg)
        joined = ' '.join(mock_call.call_args[0][0])
        self.assertIn('deblock=filter=weak:block=4', joined)
        self.assertIn('hqdn3d=1.5:1.5:4:4', joined)
        self.assertIn('scale=1536:960:flags=lanczos', joined)
        self.assertIn('fontsize=36', joined)

        # off + 526x330: skip denoise, keep upscale
        with (
            patch.object(comma_download, 'UPSCALE_VIDEO', True),
            patch.object(comma_download, 'VIDEO_DENOISE_MODE', 'off'),
            patch.object(comma_download, 'UPSCALE_SHARPEN_STRENGTH', '0.5'),
            patch.object(comma_download, 'DEWARP_FISHEYE', False),
            patch('comma_download.probe_video_resolution', return_value=(526, 330)),
            patch('comma_download.subprocess.call', return_value=0) as mock_call,
        ):
            comma_download.WriteTextVideo('/tmp/in.ts', '/tmp/out.ts', '2026-12-22 02\\:40 AM', seg)
        joined = ' '.join(mock_call.call_args[0][0])
        self.assertNotIn('deblock=filter=', joined)
        self.assertNotIn('hqdn3d=', joined)
        self.assertIn('scale=1052:660:flags=lanczos', joined)

        # on + 1052x660: force denoise, skip redundant scale
        with (
            patch.object(comma_download, 'UPSCALE_VIDEO', True),
            patch.object(comma_download, 'VIDEO_DENOISE_MODE', 'on'),
            patch.object(comma_download, 'UPSCALE_SHARPEN_STRENGTH', '0.5'),
            patch.object(comma_download, 'DEWARP_FISHEYE', False),
            patch('comma_download.probe_video_resolution', return_value=(1052, 660)),
            patch('comma_download.subprocess.call', return_value=0) as mock_call,
        ):
            comma_download.WriteTextVideo('/tmp/in.ts', '/tmp/out.ts', '2026-12-22 02\\:40 AM', seg)
        joined = ' '.join(mock_call.call_args[0][0])
        self.assertIn('deblock=filter=weak:block=4', joined)
        self.assertIn('hqdn3d=1.5:1.5:4:4', joined)
        self.assertNotIn('scale=1052:660', joined)

        # UPSCALE_VIDEO=False + high-res input scales overlay font cleanly
        with (
            patch.object(comma_download, 'UPSCALE_VIDEO', False),
            patch.object(comma_download, 'WRITE_TIMESTAMPS', True),
            patch.object(comma_download, 'FONT_SIZE', 12),
            patch('comma_download.probe_video_resolution', return_value=(1052, 660)),
            patch('comma_download.subprocess.call', return_value=0) as mock_call,
        ):
            comma_download.WriteTextVideo('/tmp/in.ts', '/tmp/out.ts', '2026-12-22 02\\:40 AM', seg)
        joined = ' '.join(mock_call.call_args[0][0])
        self.assertIn('fontsize=24', joined)

        # config_manager validation for VIDEO_DENOISE_MODE
        for mode in ('auto', 'off', 'on'):
            cleaned, errors = config_manager.validate_updates({'VIDEO_DENOISE_MODE': mode})
            self.assertEqual(errors, [])
            self.assertEqual(cleaned['VIDEO_DENOISE_MODE'], mode)
        _, bad_mode_errors = config_manager.validate_updates({'VIDEO_DENOISE_MODE': 'ultra'})
        self.assertTrue(any('VIDEO_DENOISE_MODE' in e for e in bad_mode_errors))


class TestCommaMqttRetry(unittest.TestCase):
    def test_connect_mqtt_with_retry_exponential_backoff_and_success(self):
        import comma_mqtt

        client = MagicMock()
        client.connect.side_effect = [
            OSError(101, 'Network is unreachable'),
            OSError(111, 'Connection refused'),
            OSError(101, 'Network is unreachable'),
            0,
        ]
        sleeps = []

        ok = comma_mqtt.connect_mqtt_with_retry(
            client,
            '192.168.1.9',
            1883,
            keepalive=60,
            initial_delay=5,
            max_delay=60,
            sleep_fn=sleeps.append,
        )

        self.assertTrue(ok)
        self.assertEqual(sleeps, [5, 10, 20])
        self.assertEqual(client.connect.call_count, 4)
        client.reconnect_delay_set.assert_called_once_with(min_delay=5, max_delay=60)

    def test_connect_mqtt_with_retry_caps_backoff_at_max_delay(self):
        import comma_mqtt

        client = MagicMock()
        client.connect.side_effect = [OSError('down')] * 6 + [0]
        sleeps = []

        ok = comma_mqtt.connect_mqtt_with_retry(
            client,
            '192.168.1.9',
            1883,
            initial_delay=5,
            max_delay=60,
            sleep_fn=sleeps.append,
        )

        self.assertTrue(ok)
        self.assertEqual(sleeps, [5, 10, 20, 40, 60, 60])

    def test_connect_mqtt_with_retry_exits_cleanly_on_interrupt(self):
        import comma_mqtt

        client = MagicMock()
        client.connect.side_effect = OSError('down')

        def raise_interrupt(_delay):
            raise KeyboardInterrupt()

        ok = comma_mqtt.connect_mqtt_with_retry(
            client,
            '192.168.1.9',
            1883,
            sleep_fn=raise_interrupt,
        )

        self.assertFalse(ok)
        self.assertEqual(client.connect.call_count, 1)


if __name__ == '__main__':
    unittest.main()
