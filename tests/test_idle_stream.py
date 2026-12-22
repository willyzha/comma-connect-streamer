import io
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import MagicMock

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_SRC = os.path.join(_ROOT, 'src')
if _SRC not in sys.path:
    sys.path.insert(0, _SRC)

import config_manager
from fifo_streamer import ClipsFifo, GenericSegment
from frigate_control import FrigateController
from status_card import StatusCardRenderer, format_status_text


class _FakeHttpResp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
        return False


class TestFrigateController(unittest.TestCase):
    def _make_controller(self, mode, urlopen_fn=None):
        fake_client = MagicMock()
        fake_info = MagicMock()
        fake_client.publish.return_value = fake_info
        ctrl = FrigateController(
            mode=mode,
            mqtt_host='192.168.1.9',
            mqtt_port=1883,
            topic_prefix='frigate',
            camera_name='comma_dashcam',
            client_factory=lambda: fake_client,
            urlopen_fn=urlopen_fn,
        )
        return ctrl, fake_client

    def test_auto_disable_topics(self):
        ctrl, client = self._make_controller('frigate_auto_disable')
        self.assertTrue(ctrl.activate_for_stream())
        published = [(c.args[0], c.args[1]) for c in client.publish.call_args_list]
        self.assertEqual(published, [
            ('frigate/comma_dashcam/enabled/set', 'ON'),
            ('frigate/comma_dashcam/recordings/set', 'ON'),
            ('frigate/comma_dashcam/detect/set', 'ON'),
        ])

        client.publish.reset_mock()
        self.assertTrue(ctrl.deactivate_after_stream())
        published_off = [(c.args[0], c.args[1]) for c in client.publish.call_args_list]
        self.assertEqual(published_off, [
            ('frigate/comma_dashcam/enabled/set', 'OFF'),
        ])

    def test_record_pause_topics(self):
        ctrl, client = self._make_controller('frigate_record_pause')
        self.assertTrue(ctrl.activate_for_stream())
        published = [(c.args[0], c.args[1]) for c in client.publish.call_args_list]
        self.assertEqual(published, [
            ('frigate/comma_dashcam/recordings/set', 'ON'),
            ('frigate/comma_dashcam/detect/set', 'ON'),
        ])

        client.publish.reset_mock()
        self.assertTrue(ctrl.deactivate_after_stream())
        published_off = [(c.args[0], c.args[1]) for c in client.publish.call_args_list]
        self.assertEqual(published_off, [
            ('frigate/comma_dashcam/recordings/set', 'OFF'),
            ('frigate/comma_dashcam/detect/set', 'OFF'),
        ])

    def test_always_on_is_noop(self):
        ctrl, client = self._make_controller('always_on')
        self.assertTrue(ctrl.activate_for_stream())
        self.assertTrue(ctrl.deactivate_after_stream())
        client.publish.assert_not_called()

    def test_mediamtx_reader_ready_and_wait(self):
        responses = [
            json.dumps({'ready': True, 'readers': []}).encode('utf-8'),
            json.dumps({'ready': False, 'readers': [{'type': 'rtspSession'}]}).encode('utf-8'),
            json.dumps({'ready': True, 'readers': [{'type': 'rtspSession'}]}).encode('utf-8'),
        ]
        idx = {'i': 0}

        def fake_urlopen(_req, timeout=2.0):
            body = responses[min(idx['i'], len(responses) - 1)]
            idx['i'] += 1
            return _FakeHttpResp(body)

        ctrl, _ = self._make_controller('frigate_auto_disable', urlopen_fn=fake_urlopen)
        self.assertFalse(ctrl.is_reader_ready())
        self.assertFalse(ctrl.is_reader_ready())
        self.assertTrue(ctrl.is_reader_ready())

        idx['i'] = 0
        self.assertTrue(ctrl.wait_for_reader(timeout_s=5.0, poll_interval=0.0, sleep_fn=lambda _s: None))

        def fail_urlopen(_req, timeout=2.0):
            raise OSError('connection refused')

        ctrl_down, _ = self._make_controller('frigate_auto_disable', urlopen_fn=fail_urlopen)
        self.assertFalse(ctrl_down.wait_for_reader(timeout_s=0.05, poll_interval=0.01))

    def test_publish_retries_with_backoff(self):
        fake_client = MagicMock()
        fake_info = MagicMock()
        fake_client.connect.side_effect = [
            OSError(101, 'Network is unreachable'),
            OSError(111, 'Connection refused'),
            None,
        ]
        fake_client.publish.return_value = fake_info
        sleeps = []

        ctrl = FrigateController(
            mode='frigate_auto_disable',
            mqtt_host='192.168.1.9',
            mqtt_port=1883,
            topic_prefix='frigate',
            camera_name='comma_dashcam',
            client_factory=lambda: fake_client,
        )
        ok = ctrl.deactivate_after_stream(max_attempts=4, retry_delay=5.0, sleep_fn=sleeps.append)
        self.assertTrue(ok)
        self.assertEqual(sleeps, [5.0, 10.0])
        self.assertEqual(fake_client.connect.call_count, 3)
        fake_client.publish.assert_called_once_with('frigate/comma_dashcam/enabled/set', 'OFF', qos=1, retain=False)

    def test_availability_message_handling(self):
        ctrl, _ = self._make_controller('frigate_auto_disable')
        calls = []

        def cb():
            calls.append('online')

        # 1. Initial retained online on subscribe is ignored
        self.assertFalse(ctrl._handle_availability_message('frigate/available', 'online', True, cb))
        self.assertEqual(calls, [])

        # 2. Live online (retain=False) triggers callback
        self.assertTrue(ctrl._handle_availability_message('frigate/available', 'online', False, cb))
        self.assertEqual(calls, ['online'])

        # 3. offline does not trigger callback; subsequent online (even retain=True) triggers
        self.assertFalse(ctrl._handle_availability_message('frigate/available', 'offline', True, cb))
        self.assertEqual(calls, ['online'])
        self.assertTrue(ctrl._handle_availability_message('frigate/available', 'online', True, cb))
        self.assertEqual(calls, ['online', 'online'])

        # 4. Unrelated topic ignored
        self.assertFalse(ctrl._handle_availability_message('other/available', 'online', False, cb))
        self.assertEqual(calls, ['online', 'online'])


class TestStatusCardRenderer(unittest.TestCase):
    def test_format_status_text_fields(self):
        text = format_status_text({
            'device_state': 'standby',
            'battery_voltage': 12.18,
            'address': '123 Main St, Salt Lake City, UT',
            'lat': 40.76,
            'lng': -111.87,
            'time': 1797902601000,
        })
        self.assertIn('COMMA DASHCAM  |  STANDBY', text)
        self.assertIn('12V Battery: 12.18 V', text)
        self.assertIn('Location: 123 Main St, Salt Lake City, UT', text)
        self.assertIn('Last Fix:', text)

        empty_text = format_status_text(None)
        self.assertIn('PARKED', empty_text)

    def test_render_caching_and_fallback(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            loc_file = os.path.join(tmpdir, 'last_location.json')
            fallback_file = os.path.join(tmpdir, 'offline.ts')
            with open(fallback_file, 'wb') as f:
                f.write(b'FALLBACK_TS')
            with open(loc_file, 'w', encoding='utf-8') as f:
                json.dump({'device_state': 'standby', 'battery_voltage': 12.2, 'lat': 40.1, 'lng': -111.8}, f)

            calls = []

            def fake_ffmpeg(cmd, **kwargs):
                calls.append(cmd)
                out_path = cmd[-1]
                with open(out_path, 'wb') as f:
                    f.write(f'RENDER_{len(calls)}'.encode('ascii'))
                return 0

            renderer = StatusCardRenderer(
                width=1052,
                height=660,
                location_cache_path=loc_file,
                fallback_clip_path=fallback_file,
                cache_dir=tmpdir,
                dynamic_enabled=True,
                duration_s=2,
                subprocess_call=fake_ffmpeg,
            )

            first = renderer.get_bytes()
            second = renderer.get_bytes()
            self.assertEqual(first, b'RENDER_1')
            self.assertEqual(second, b'RENDER_1')
            self.assertEqual(len(calls), 1)
            self.assertIn('color=c=#111827:s=1052x660:r=20:d=2', ' '.join(calls[0]))

            # Change battery voltage -> triggers re-render
            with open(loc_file, 'w', encoding='utf-8') as f:
                json.dump({'device_state': 'powered_off', 'battery_voltage': 12.0, 'lat': 40.1, 'lng': -111.8}, f)
            third = renderer.get_bytes()
            self.assertEqual(third, b'RENDER_2')
            self.assertEqual(len(calls), 2)

            # Fallback when ffmpeg fails
            failing_renderer = StatusCardRenderer(
                width=1052,
                height=660,
                location_cache_path=loc_file,
                fallback_clip_path=fallback_file,
                cache_dir=tmpdir,
                dynamic_enabled=True,
                subprocess_call=lambda cmd, **kw: 1,
            )
            self.assertEqual(failing_renderer.get_bytes(), b'FALLBACK_TS')


class TestOnDemandClipsFifo(unittest.TestCase):
    def test_on_demand_dormant_wake_preroll_clip_tail_idle(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            fifo_path = os.path.join(tmpdir, 'test.fifo')
            loading_path = os.path.join(tmpdir, 'loading.ts')
            clip_path = os.path.join(tmpdir, 'clip.ts')
            os.mkfifo(fifo_path)
            with open(loading_path, 'wb') as f:
                f.write(b'[PRE]')
            with open(clip_path, 'wb') as f:
                f.write(b'[REAL_CLIP]')

            events = []
            received = bytearray()
            stop_reader = threading.Event()
            reader_started = threading.Event()

            def start_reader():
                reader_started.set()
                rfd = os.open(fifo_path, os.O_RDONLY)
                try:
                    while not stop_reader.is_set():
                        chunk = os.read(rfd, 4096)
                        if not chunk:
                            break
                        received.extend(chunk)
                finally:
                    os.close(rfd)

            reader_thread_holder = {}

            def on_start():
                events.append('start')
                t = threading.Thread(target=start_reader, daemon=True)
                reader_thread_holder['t'] = t
                t.start()

            def on_idle():
                events.append('idle')
                stop_reader.set()

            fifo = ClipsFifo(
                fifo_path=fifo_path,
                loading_clip_path=loading_path,
                offline_clip_bytes_source=b'[CARD]',
                delete_clips=False,
                write_timestamps=False,
                on_demand=True,
                on_stream_start=on_start,
                on_stream_idle=on_idle,
                is_reader_ready_func=lambda: reader_started.is_set(),
                offline_bytes_provider=lambda: b'[CARD]',
                preroll_seconds=1,
                tail_seconds=1,
                chunk_duration_seconds=0.1,
                idle_poll_interval=0.1,
                fifo_open_timeout_s=5.0,
                idle_disconnect_grace_s=0.0,
                idle_pre_disable_delay_s=0.0,
            )

            try:
                # Stay dormant while no clip and no reader
                time.sleep(0.35)
                self.assertEqual(events, [])

                seg = GenericSegment('r1', 0, 1700000000000, 1700000060000, 'http://example/0')
                fifo.AddClip(seg, clip_path)

                # Wait for start -> preroll -> real clip -> tail -> idle
                deadline = time.monotonic() + 8.0
                while 'idle' not in events and time.monotonic() < deadline:
                    time.sleep(0.1)

                self.assertEqual(events, ['start', 'idle'])
                payload = bytes(received)
                self.assertIn(b'[PRE]', payload)
                self.assertIn(b'[REAL_CLIP]', payload)
                self.assertIn(b'[CARD]', payload)
                self.assertLess(payload.index(b'[PRE]'), payload.index(b'[REAL_CLIP]'))
                self.assertLess(payload.index(b'[REAL_CLIP]'), payload.index(b'[CARD]'))
            finally:
                stop_reader.set()
                fifo.Stop()
                rt = reader_thread_holder.get('t')
                if rt:
                    rt.join(timeout=2)

    def test_on_demand_suppresses_manual_reader_during_idle_grace(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            fifo_path = os.path.join(tmpdir, 'grace.fifo')
            loading_path = os.path.join(tmpdir, 'loading.ts')
            clip_path = os.path.join(tmpdir, 'clip.ts')
            os.mkfifo(fifo_path)
            with open(loading_path, 'wb') as f:
                f.write(b'[PRE]')
            with open(clip_path, 'wb') as f:
                f.write(b'[CLIP]')

            idle_event = threading.Event()
            stop_reader = threading.Event()
            grace_received = bytearray()

            fifo = ClipsFifo(
                fifo_path=fifo_path,
                loading_clip_path=loading_path,
                offline_clip_bytes_source=b'[CARD]',
                delete_clips=False,
                write_timestamps=False,
                on_demand=True,
                on_stream_start=lambda: None,
                on_stream_idle=idle_event.set,
                is_reader_ready_func=lambda: True,
                offline_bytes_provider=lambda: b'[CARD]',
                preroll_seconds=0,
                tail_seconds=0,
                chunk_duration_seconds=0.1,
                idle_poll_interval=0.05,
                fifo_open_timeout_s=5.0,
                idle_disconnect_grace_s=0.5,
                idle_pre_disable_delay_s=0.0,
            )

            try:
                # Drain the clip on a background reader until FIFO closes on idle
                def drain_clip():
                    rfd = os.open(fifo_path, os.O_RDONLY)
                    try:
                        while not stop_reader.is_set():
                            chunk = os.read(rfd, 4096)
                            if not chunk:
                                break
                    finally:
                        os.close(rfd)

                t1 = threading.Thread(target=drain_clip, daemon=True)
                t1.start()

                seg = GenericSegment('r1', 0, 1700000000000, 1700000060000, 'http://example/0')
                fifo.AddClip(seg, clip_path)
                self.assertTrue(idle_event.wait(timeout=5.0))
                t1.join(timeout=2.0)

                # Re-open immediately as a simulated go2rtc reconnect during grace period
                rfd2 = os.open(fifo_path, os.O_RDONLY | os.O_NONBLOCK)
                try:
                    # Wait briefly within grace window: writer MUST stay dormant
                    time.sleep(0.25)
                    try:
                        data_during = os.read(rfd2, 4096)
                    except BlockingIOError:
                        data_during = b''
                    self.assertEqual(data_during, b'')

                    # After grace window expires, manual reader receives status card
                    deadline = time.monotonic() + 2.0
                    while time.monotonic() < deadline and b'[CARD]' not in bytes(grace_received):
                        try:
                            chunk = os.read(rfd2, 4096)
                            if chunk:
                                grace_received.extend(chunk)
                        except BlockingIOError:
                            time.sleep(0.05)
                    self.assertIn(b'[CARD]', bytes(grace_received))
                finally:
                    os.close(rfd2)
            finally:
                stop_reader.set()
                fifo.Stop()

    def test_on_demand_closes_fifo_before_idle_callback_and_initial_grace(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            fifo_path = os.path.join(tmpdir, 'order.fifo')
            loading_path = os.path.join(tmpdir, 'loading.ts')
            clip_path = os.path.join(tmpdir, 'clip.ts')
            os.mkfifo(fifo_path)
            with open(loading_path, 'wb') as f:
                f.write(b'[PRE]')
            with open(clip_path, 'wb') as f:
                f.write(b'[CLIP]')

            timeline = []
            reader_eof = threading.Event()

            def on_idle():
                timeline.append(('idle_cb', reader_eof.is_set(), time.monotonic()))

            fifo = ClipsFifo(
                fifo_path=fifo_path,
                loading_clip_path=loading_path,
                offline_clip_bytes_source=b'[CARD]',
                delete_clips=False,
                write_timestamps=False,
                on_demand=True,
                on_stream_start=lambda: None,
                on_stream_idle=on_idle,
                is_reader_ready_func=lambda: True,
                offline_bytes_provider=lambda: b'[CARD]',
                preroll_seconds=0,
                tail_seconds=0,
                chunk_duration_seconds=0.1,
                idle_poll_interval=0.05,
                fifo_open_timeout_s=5.0,
                idle_disconnect_grace_s=0.0,
                idle_pre_disable_delay_s=0.3,
                initial_idle_grace_s=0.4,
            )

            try:
                # Startup initial_idle_grace_s suppresses manual reader
                rfd_init = os.open(fifo_path, os.O_RDONLY | os.O_NONBLOCK)
                try:
                    time.sleep(0.2)
                    try:
                        startup_data = os.read(rfd_init, 4096)
                    except BlockingIOError:
                        startup_data = b''
                    self.assertEqual(startup_data, b'')
                finally:
                    os.close(rfd_init)

                # Wait past initial grace, stream a clip, confirm reader hits EOF BEFORE on_idle
                time.sleep(0.3)

                def read_until_eof():
                    rfd = os.open(fifo_path, os.O_RDONLY)
                    try:
                        while True:
                            chunk = os.read(rfd, 4096)
                            if not chunk:
                                break
                        reader_eof.set()
                        timeline.append(('eof', True, time.monotonic()))
                    finally:
                        os.close(rfd)

                rt = threading.Thread(target=read_until_eof, daemon=True)
                rt.start()

                seg = GenericSegment('r1', 0, 1700000000000, 1700000060000, 'http://example/0')
                fifo.AddClip(seg, clip_path)

                self.assertTrue(reader_eof.wait(timeout=5.0))
                rt.join(timeout=2.0)

                deadline = time.monotonic() + 3.0
                while not any(e[0] == 'idle_cb' for e in timeline) and time.monotonic() < deadline:
                    time.sleep(0.05)

                idle_events = [e for e in timeline if e[0] == 'idle_cb']
                eof_events = [e for e in timeline if e[0] == 'eof']
                self.assertEqual(len(idle_events), 1)
                self.assertEqual(len(eof_events), 1)
                self.assertTrue(idle_events[0][1])
                self.assertGreaterEqual(idle_events[0][2] - eof_events[0][2], 0.25)
            finally:
                fifo.Stop()

    def test_request_idle_resync_closes_manual_reader_before_idle_callback(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            fifo_path = os.path.join(tmpdir, 'resync.fifo')
            loading_path = os.path.join(tmpdir, 'loading.ts')
            os.mkfifo(fifo_path)
            with open(loading_path, 'wb') as f:
                f.write(b'[PRE]')

            timeline = []
            reader_eof = threading.Event()
            saw_card = threading.Event()

            def on_idle():
                timeline.append(('idle_cb', reader_eof.is_set(), time.monotonic()))

            fifo = ClipsFifo(
                fifo_path=fifo_path,
                loading_clip_path=loading_path,
                offline_clip_bytes_source=b'[CARD]',
                delete_clips=False,
                write_timestamps=False,
                on_demand=True,
                on_stream_start=lambda: None,
                on_stream_idle=on_idle,
                is_reader_ready_func=lambda: True,
                offline_bytes_provider=lambda: b'[CARD]',
                preroll_seconds=0,
                tail_seconds=0,
                chunk_duration_seconds=0.1,
                idle_poll_interval=0.05,
                fifo_open_timeout_s=5.0,
                idle_disconnect_grace_s=0.5,
                idle_pre_disable_delay_s=0.25,
                initial_idle_grace_s=0.0,
            )

            try:
                def manual_reader():
                    rfd = os.open(fifo_path, os.O_RDONLY)
                    try:
                        while True:
                            chunk = os.read(rfd, 4096)
                            if not chunk:
                                break
                            if b'[CARD]' in chunk:
                                saw_card.set()
                        reader_eof.set()
                        timeline.append(('eof', True, time.monotonic()))
                    finally:
                        os.close(rfd)

                rt = threading.Thread(target=manual_reader, daemon=True)
                rt.start()
                self.assertTrue(saw_card.wait(timeout=3.0))

                # Frigate birth arrives while parked with manual reader active
                fifo.request_idle_resync()

                self.assertTrue(reader_eof.wait(timeout=3.0))
                rt.join(timeout=2.0)

                deadline = time.monotonic() + 3.0
                while not any(e[0] == 'idle_cb' for e in timeline) and time.monotonic() < deadline:
                    time.sleep(0.05)

                idle_events = [e for e in timeline if e[0] == 'idle_cb']
                eof_events = [e for e in timeline if e[0] == 'eof']
                self.assertEqual(len(idle_events), 1)
                self.assertEqual(len(eof_events), 1)
                self.assertTrue(idle_events[0][1])
                self.assertGreaterEqual(idle_events[0][2] - eof_events[0][2], 0.2)

                # Immediate reconnect suppressed during idle_disconnect_grace_s
                rfd2 = os.open(fifo_path, os.O_RDONLY | os.O_NONBLOCK)
                try:
                    time.sleep(0.15)
                    try:
                        data = os.read(rfd2, 4096)
                    except BlockingIOError:
                        data = b''
                    self.assertEqual(data, b'')
                finally:
                    os.close(rfd2)
            finally:
                fifo.Stop()


class TestIdleConfigSchema(unittest.TestCase):
    def test_validate_idle_stream_config(self):
        cleaned, errors = config_manager.validate_updates({
            'IDLE_STREAM_MODE': 'frigate_auto_disable',
            'DYNAMIC_OFFLINE_CARD': 'true',
            'FRIGATE_MQTT_PREFIX': 'frigate',
            'FRIGATE_CAMERA_NAME': 'comma_dashcam',
            'FRIGATE_PREROLL_SECONDS': '6',
            'FRIGATE_TAIL_SECONDS': '15',
        })
        self.assertEqual(errors, [])
        self.assertEqual(cleaned['IDLE_STREAM_MODE'], 'frigate_auto_disable')
        self.assertEqual(cleaned['DYNAMIC_OFFLINE_CARD'], 'True')
        self.assertEqual(cleaned['FRIGATE_PREROLL_SECONDS'], '6')
        self.assertEqual(cleaned['FRIGATE_TAIL_SECONDS'], '15')

        _, bad_errors = config_manager.validate_updates({
            'IDLE_STREAM_MODE': 'bogus',
            'FRIGATE_PREROLL_SECONDS': '99',
            'FRIGATE_TAIL_SECONDS': '1',
        })
        self.assertEqual(len(bad_errors), 3)


if __name__ == '__main__':
    unittest.main()
