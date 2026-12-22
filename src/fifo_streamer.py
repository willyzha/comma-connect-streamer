import errno
import os
import threading
import queue
import logging
from os import path
from dataclasses import dataclass
import time
import sys
import pathlib
from datetime import datetime, timezone
try:
    from zoneinfo import ZoneInfo
except ImportError:
    from backports.zoneinfo import ZoneInfo

# Named logger for the streamer
logger = logging.getLogger('streamer')

# Define a default Segment dataclass for type hinting in the generic ClipsFifo,
# though specific applications can pass their own.
@dataclass
class GenericSegment:
  route_name: str
  segment_num: int
  start_time: int
  end_time: int
  download_url: str
  timezone: str = "UTC"

  def unique_name(self):
    return self.route_name + "-" + str(self.segment_num)

class ClipsFifo:
  def __init__(self,
               fifo_path: str,
               loading_clip_path: str,
               offline_clip_bytes_source: bytes | str, # Can be path or actual bytes
               delete_clips: bool = False,
               write_timestamps: bool = False,
               write_text_video_func = None, # Function to call to write text video: func(input_video, output_video, timestamp_str, segment)
               mark_segment_processed_func = None, # Function to call to mark segment processed: func(segment)
               segment_dataclass = GenericSegment, # Dataclass type for segment, allows for specific type hinting
               on_demand: bool = False,
               on_stream_start = None,
               on_stream_idle = None,
               is_reader_ready_func = None,
               offline_bytes_provider = None,
               preroll_seconds: int = 6,
               tail_seconds: int = 15,
               chunk_duration_seconds: float = 2.0,
               fifo_open_timeout_s: float = 15.0,
               idle_poll_interval: float = 1.0,
               idle_disconnect_grace_s: float = 25.0,
               idle_pre_disable_delay_s: float = 2.0,
               initial_idle_grace_s: float = 0.0,
               manual_off_cooldown_s: float = 300.0,
               state_file_path: str | None = None,
               write_chunk_size: int = 65536,
              ):
    self.__fifo_path = fifo_path
    self.__loading_clip_path = loading_clip_path
    self.__offline_clip_bytes_source = offline_clip_bytes_source # Path to offline clip or bytes
    self.__delete_clips = delete_clips
    self.__write_timestamps = write_timestamps
    self.__write_text_video_func = write_text_video_func
    self.__mark_segment_processed_func = mark_segment_processed_func
    self.__segment_dataclass = segment_dataclass # Store the dataclass type if needed for internal operations
    self.__on_demand = bool(on_demand)
    self.__on_stream_start = on_stream_start
    self.__on_stream_idle = on_stream_idle
    self.__is_reader_ready_func = is_reader_ready_func
    self.__offline_bytes_provider = offline_bytes_provider
    self.__preroll_seconds = max(0, int(preroll_seconds))
    self.__tail_seconds = max(0, int(tail_seconds))
    self.__chunk_duration_seconds = max(0.1, float(chunk_duration_seconds))
    self.__fifo_open_timeout_s = max(0.5, float(fifo_open_timeout_s))
    self.__idle_poll_interval = max(0.05, float(idle_poll_interval))
    self.__idle_disconnect_grace_s = max(0.0, float(idle_disconnect_grace_s))
    self.__idle_pre_disable_delay_s = max(0.0, float(idle_pre_disable_delay_s))
    self.__initial_idle_grace_s = max(0.0, float(initial_idle_grace_s))
    self.__manual_off_cooldown_s = max(0.0, float(manual_off_cooldown_s))
    self.__state_file_path = state_file_path
    self.__write_chunk_size = max(1024, int(write_chunk_size))
    self.__last_state_tuple = None
    self.__manage_preroll = bool(self.__on_demand or self.__on_stream_start is not None)
    self.__cached_offline_bytes: bytes | None = None
    self.__cached_loading_bytes: bytes | None = None

    self.__run = True
    self.__idle_resync_event = threading.Event()
    self.__external_disable_event = threading.Event()
    self.__external_enable_event = threading.Event()
    self.__setup_fifo = queue.Queue(maxsize=10)
    self.__fifo = queue.Queue(maxsize=10)
    self.__callback_fifo = queue.Queue()
    self.__t0 = threading.Thread(target=self.__ProcessSetup, name="FifoSetupThread")
    self.__t1 = threading.Thread(target=self.__ProcessQueue, name="FifoProcessThread")
    self.__t2 = threading.Thread(target=self.__ProcessCallback, name="FifoCallbackThread")
    self.__t0.start()
    self.__t1.start()
    self.__t2.start()

    self.__watchdog = threading.Thread(target=self.__Watchdog, name="FifoWatchdog")
    self.__watchdog.start()

  def request_idle_resync(self) -> None:
    """Ask the queue thread to re-apply idle Frigate disable when parked."""
    self.__idle_resync_event.set()

  def notify_camera_enabled_state(self, enabled: bool) -> None:
    """Notify streamer of a live Frigate camera enabled/state transition."""
    if enabled:
      self.__external_enable_event.set()
      self.__external_disable_event.clear()
    else:
      self.__external_disable_event.set()
      self.__external_enable_event.clear()

  def _write_stream_state(self, stream_active: bool, queued_clips: int, paused_manual_off: bool) -> None:
    if not self.__state_file_path:
      return
    state_tuple = (bool(stream_active), max(0, int(queued_clips)), bool(paused_manual_off))
    if state_tuple == self.__last_state_tuple:
      return
    self.__last_state_tuple = state_tuple
    try:
      import json
      state_dir = os.path.dirname(os.path.abspath(self.__state_file_path))
      if state_dir:
        os.makedirs(state_dir, exist_ok=True)
      tmp_path = f"{self.__state_file_path}.tmp"
      payload = {
          'active': state_tuple[0],
          'queued_clips': state_tuple[1],
          'paused_manual_off': state_tuple[2],
          'updated_at': time.time(),
      }
      with open(tmp_path, 'w', encoding='utf-8') as f:
        json.dump(payload, f)
      os.replace(tmp_path, self.__state_file_path)
    except Exception:
      pass

  def _write_bytes_interruptible(self, fifo_fp, data: bytes) -> str:
    view = memoryview(data)
    total = len(view)
    offset = 0
    chunk = self.__write_chunk_size
    while offset < total:
      if not self.__run:
        return 'stopped'
      if self.__external_disable_event.is_set():
        return 'external_off'
      end = min(offset + chunk, total)
      fifo_fp.write(view[offset:end])
      offset = end
    if not self.__run:
      return 'stopped'
    if self.__external_disable_event.is_set():
      return 'external_off'
    fifo_fp.flush()
    return 'ok'

  def AddClip(self, segment, clip_file: str, callback=None) -> bool:
    # Queue the file path with shutdown-aware retry so large backlogs never raise queue.Full.
    logger.debug(f"Adding clip to setup queue: {clip_file}")
    while self.__run:
      try:
        self.__setup_fifo.put((segment, clip_file, callback), timeout=1.0)
        return True
      except queue.Full:
        continue
    return False

  def __ProcessSetup(self):
    while self.__run:
      try:
        segment, clip_file, callback = self.__setup_fifo.get(timeout=1)
      except queue.Empty:
        continue

      logger.debug(f"__ProcessSetup: processing {clip_file}")

      final_clip_file = clip_file

      # Handle Timestamp/Text writing here (Background Thread)
      if self.__write_timestamps and segment is not None and self.__write_text_video_func is not None:
          try:
            p = pathlib.Path(clip_file)
            # Use clip_file's directory
            text_clip = path.join(path.dirname(clip_file), f"{p.stem}-text{p.suffix}")
            
            # Convert UTC timestamp to local timezone
            dt_utc = datetime.fromtimestamp(segment.start_time / 1000, tz=timezone.utc)
            try:
                dt_local = dt_utc.astimezone(ZoneInfo(segment.timezone))
            except Exception as e:
                logger.warning(f"Error converting to timezone {segment.timezone}, falling back to UTC: {e}")
                dt_local = dt_utc

            timestamp_str = dt_local.strftime(r'%Y-%m-%d %I\:%M %p %Z')
            
            # This blocking call now happens in the background
            self.__write_text_video_func(clip_file, text_clip, timestamp_str, segment)

            final_clip_file = text_clip

            # Handle deletion of the *original* clip if needed
            if self.__delete_clips:
                try:
                    if os.path.exists(clip_file):
                        os.remove(clip_file)
                except OSError as e:
                    logger.error(f"Error removing original clip {clip_file}: {e}")
          
          except Exception as e:
            logger.error(f"Error applying timestamps to {clip_file}: {e}")
            final_clip_file = clip_file # Fallback to original

      # Read file into RAM (Preserving User Preference)
      clip_bytes = b""
      try:
          with open(final_clip_file, "rb") as fp:
             clip_bytes = fp.read()
      except Exception as e:
          logger.error(f"Error reading clip {final_clip_file}: {e}")
          self.__setup_fifo.task_done()
          continue

      logger.debug(f"__ProcessSetup: loaded {len(clip_bytes)} bytes")

      # In legacy mode, queue a loading clip bridge when FIFO queue is empty
      if not self.__manage_preroll and self.__fifo.empty() and self.__loading_clip_path:
        try:
          with open(self.__loading_clip_path, "rb") as fp:
            logger.debug("Queueing loading clip bridge")
            self.__fifo.put((None, self.__loading_clip_path, fp.read(), None), timeout=120)
        except FileNotFoundError:
          logger.warning(f"Loading clip not found at {self.__loading_clip_path}")
        except Exception as e:
          logger.error(f"Error reading loading clip: {e}")
      
      self.__fifo.put((segment, final_clip_file, clip_bytes, callback), timeout=120)
      self.__setup_fifo.task_done()

  def _get_offline_bytes(self) -> bytes:
    if self.__offline_bytes_provider is not None:
      try:
        data = self.__offline_bytes_provider()
        if data:
          return data
      except Exception as e:
        logger.error(f"Error from offline_bytes_provider: {e}")
    if self.__cached_offline_bytes is not None:
      return self.__cached_offline_bytes
    if isinstance(self.__offline_clip_bytes_source, str):
      with open(self.__offline_clip_bytes_source, "rb") as frame:
        self.__cached_offline_bytes = frame.read()
    else:
      self.__cached_offline_bytes = self.__offline_clip_bytes_source or b""
    return self.__cached_offline_bytes

  def _get_loading_bytes(self) -> bytes:
    if self.__cached_loading_bytes is not None:
      return self.__cached_loading_bytes
    if self.__loading_clip_path and os.path.isfile(self.__loading_clip_path):
      try:
        with open(self.__loading_clip_path, "rb") as fp:
          self.__cached_loading_bytes = fp.read()
          return self.__cached_loading_bytes
      except Exception as e:
        logger.warning(f"Error reading loading clip {self.__loading_clip_path}: {e}")
    return self._get_offline_bytes()

  def _try_open_fifo_nonblocking(self):
    try:
      fd = os.open(self.__fifo_path, os.O_WRONLY | os.O_NONBLOCK)
      os.set_blocking(fd, True)
      return os.fdopen(fd, "wb")
    except FileNotFoundError:
      try:
        os.mkfifo(self.__fifo_path)
      except FileExistsError:
        pass
      return None
    except OSError as e:
      if e.errno in (errno.ENXIO, errno.EAGAIN):
        return None
      raise

  def _wait_open_fifo_for_stream(self):
    deadline = time.monotonic() + self.__fifo_open_timeout_s
    while self.__run:
      fp = self._try_open_fifo_nonblocking()
      if fp is not None:
        logger.debug(f"Opened FIFO for active stream: {self.__fifo_path}")
        return fp
      if time.monotonic() >= deadline:
        logger.warning(f"Timed out waiting for FIFO reader on {self.__fifo_path}.")
        return None
      time.sleep(0.25)
    return None

  def _run_preroll(self, fifo_fp):
    if self.__preroll_seconds <= 0:
      return fifo_fp
    preroll_bytes = self._get_loading_bytes()
    if not preroll_bytes:
      return fifo_fp

    start = time.monotonic()
    min_ready_wait = min(self.__preroll_seconds, 4)
    max_wait = self.__preroll_seconds + 6.0
    ready_since = None
    logger.info("Streaming wake pre-roll while waiting for RTSP reader...")

    while self.__run:
      if self.__external_disable_event.is_set():
        try:
          fifo_fp.close()
        except Exception:
          pass
        return None
      try:
        status = self._write_bytes_interruptible(fifo_fp, preroll_bytes)
        if status != 'ok':
          try:
            fifo_fp.close()
          except Exception:
            pass
          return None
      except BrokenPipeError:
        logger.warning(f"Broken pipe during pre-roll on {self.__fifo_path}.")
        try:
          fifo_fp.close()
        except Exception:
          pass
        return None

      now = time.monotonic()
      elapsed = now - start

      if self.__is_reader_ready_func is None:
        if elapsed >= self.__preroll_seconds:
          return fifo_fp
      else:
        try:
          ready = bool(self.__is_reader_ready_func())
        except Exception:
          ready = False
        if ready:
          if ready_since is None:
            ready_since = now
            logger.info("MediaMTX reader ready; completing lock-in pre-roll before real clip.")
          if (now - ready_since) >= 2.0 and elapsed >= min_ready_wait:
            return fifo_fp
        else:
          ready_since = None

        if elapsed >= max_wait:
          logger.warning("Pre-roll handshake timed out; proceeding with real clip.")
          return fifo_fp

      time.sleep(min(0.5, self.__chunk_duration_seconds))
    return fifo_fp

  def __ProcessQueue(self):
    fifo_fp = None
    stream_active = False
    idle_since = None
    pending_item = None
    manual_off_until = 0.0
    suppress_manual_until = (
        time.monotonic() + self.__initial_idle_grace_s
        if (self.__on_demand and self.__initial_idle_grace_s > 0.0)
        else 0.0
    )

    def _close_fp(fp):
      if fp is not None:
        try:
          fp.close()
        except Exception:
          pass
      return None

    def _sleep_interruptible(seconds: float, break_on_enable: bool = False):
      deadline = time.monotonic() + max(0.0, float(seconds))
      while self.__run and time.monotonic() < deadline:
        if break_on_enable and self.__external_enable_event.is_set():
          return
        time.sleep(min(0.2, max(0.01, deadline - time.monotonic())))

    def _queued_total(cur_pending) -> int:
      return (1 if cur_pending is not None else 0) + self.__fifo.qsize() + self.__setup_fifo.qsize()

    self._write_stream_state(False, 0, False)

    while self.__run:
      if self.__external_enable_event.is_set():
        self.__external_enable_event.clear()
        self.__external_disable_event.clear()
        if manual_off_until > 0.0:
          logger.info("Camera manually enabled; resuming queued clips immediately.")
        manual_off_until = 0.0

      # When queue is empty (and no pending retry clip), handle tail flush, manual disable, idle resync, or dormant idle
      if pending_item is None and self.__fifo.empty():
        if self.__external_disable_event.is_set():
          self.__external_disable_event.clear()
          if stream_active:
            fifo_fp = _close_fp(fifo_fp)
            stream_active = False
            idle_since = None
            suppress_manual_until = time.monotonic() + self.__idle_disconnect_grace_s
            logger.info("Camera manually disabled during idle tail; closed FIFO immediately.")
            self._write_stream_state(False, _queued_total(pending_item), False)
            continue
          if fifo_fp is not None:
            fifo_fp = _close_fp(fifo_fp)
            suppress_manual_until = time.monotonic() + self.__idle_disconnect_grace_s
            logger.info("Camera manually disabled while serving parked status card; closed FIFO immediately.")
            self._write_stream_state(False, _queued_total(pending_item), False)
            continue

        if stream_active:
          self.__idle_resync_event.clear()
          if not self.__setup_fifo.empty():
            idle_since = None
          elif idle_since is None:
            idle_since = time.monotonic()

          elapsed_idle = (time.monotonic() - idle_since) if idle_since is not None else 0.0
          if self.__tail_seconds > 0 and elapsed_idle < self.__tail_seconds:
            if fifo_fp is None:
              fifo_fp = self._try_open_fifo_nonblocking()
            if fifo_fp is not None:
              try:
                status = self._write_bytes_interruptible(fifo_fp, self._get_offline_bytes())
                if status == 'external_off':
                  self.__external_disable_event.clear()
                  fifo_fp = _close_fp(fifo_fp)
                  stream_active = False
                  idle_since = None
                  suppress_manual_until = time.monotonic() + self.__idle_disconnect_grace_s
                  logger.info("Camera manually disabled during idle tail; closed FIFO immediately.")
                  self._write_stream_state(False, _queued_total(pending_item), False)
                  continue
                if status == 'stopped':
                  break
              except BrokenPipeError:
                logger.warning(f"Broken pipe during tail flush on {self.__fifo_path}. Closing...")
                fifo_fp = _close_fp(fifo_fp)
              except Exception as e:
                logger.error(f"Error writing tail frame: {e}")
            self._write_stream_state(True, _queued_total(pending_item), False)
            _sleep_interruptible(min(0.5, self.__chunk_duration_seconds))
            continue

          # Tail flush finished: in on-demand mode close FIFO and pause briefly
          # BEFORE sending enabled=OFF so Frigate's stop_ffmpeg().communicate() cannot
          # buffer gigabytes of live rawvideo frames and trigger cgroup OOM-kill.
          stream_active = False
          idle_since = None
          if self.__on_demand:
            fifo_fp = _close_fp(fifo_fp)
            suppress_manual_until = time.monotonic() + self.__idle_disconnect_grace_s
            logger.info(
                f"Stream idle; closed FIFO before Frigate disable "
                f"(grace={self.__idle_disconnect_grace_s:.0f}s)."
            )
            if self.__idle_pre_disable_delay_s > 0.0 and self.__run:
              delay_deadline = time.monotonic() + self.__idle_pre_disable_delay_s
              while self.__run and self.__fifo.empty() and time.monotonic() < delay_deadline:
                time.sleep(min(0.25, max(0.01, delay_deadline - time.monotonic())))
              if not self.__fifo.empty():
                continue
          self._write_stream_state(False, _queued_total(pending_item), False)
          if self.__on_stream_idle is not None:
            try:
              self.__on_stream_idle()
            except Exception as e:
              logger.error(f"Error in on_stream_idle callback: {e}")
          continue

        # Not stream_active
        self._write_stream_state(False, _queued_total(pending_item), False)
        if self.__idle_resync_event.is_set():
          self.__idle_resync_event.clear()
          logger.info("Applying Frigate idle resync (closing FIFO before disabling camera).")
          if self.__on_demand:
            fifo_fp = _close_fp(fifo_fp)
            suppress_manual_until = time.monotonic() + self.__idle_disconnect_grace_s
            if self.__idle_pre_disable_delay_s > 0.0 and self.__run:
              delay_deadline = time.monotonic() + self.__idle_pre_disable_delay_s
              while self.__run and self.__fifo.empty() and time.monotonic() < delay_deadline:
                time.sleep(min(0.25, max(0.01, delay_deadline - time.monotonic())))
              if not self.__fifo.empty():
                continue
          if self.__on_stream_idle is not None:
            try:
              self.__on_stream_idle()
            except Exception as e:
              logger.error(f"Error in on_stream_idle callback (resync): {e}")
          continue

        if self.__on_demand:
          if fifo_fp is None:
            if time.monotonic() < suppress_manual_until:
              time.sleep(self.__idle_poll_interval)
              continue
            try:
              fifo_fp = self._try_open_fifo_nonblocking()
            except Exception as e:
              logger.error(f"Error probing FIFO {self.__fifo_path}: {e}")
              time.sleep(self.__idle_poll_interval)
              continue
            if fifo_fp is None:
              time.sleep(self.__idle_poll_interval)
              continue
            logger.info("Manual RTSP reader detected while parked; serving status card.")
          try:
            status = self._write_bytes_interruptible(fifo_fp, self._get_offline_bytes())
            if status == 'external_off':
              self.__external_disable_event.clear()
              fifo_fp = _close_fp(fifo_fp)
              suppress_manual_until = time.monotonic() + self.__idle_disconnect_grace_s
              logger.info("Camera manually disabled while serving parked status card; closed FIFO immediately.")
              continue
            if status == 'stopped':
              break
          except BrokenPipeError:
            logger.info("Manual RTSP reader disconnected; returning to dormant idle.")
            fifo_fp = _close_fp(fifo_fp)
            time.sleep(self.__idle_poll_interval)
            continue
          except Exception as e:
            logger.error(f"Error writing on-demand status card: {e}")
            time.sleep(self.__idle_poll_interval)
          time.sleep(min(0.5, self.__chunk_duration_seconds))
          continue

        # Legacy / frigate_record_pause always-connected FIFO mode
        if fifo_fp is None:
          try:
            fifo_fp = open(self.__fifo_path, "wb")
            logger.debug(f"Opened FIFO: {self.__fifo_path}")
          except FileNotFoundError:
            os.mkfifo(self.__fifo_path)
            fifo_fp = open(self.__fifo_path, "wb")
          except Exception as e:
            logger.error(f"Error opening FIFO {self.__fifo_path}: {e}")
            time.sleep(5)
            continue
        try:
          fifo_fp.write(self._get_offline_bytes())
          fifo_fp.flush()
        except BrokenPipeError:
          logger.warning(f"Broken pipe while writing offline clip to {self.__fifo_path}. Reopening...")
          fifo_fp = _close_fp(fifo_fp)
          continue
        except Exception as e:
          logger.error(f"Error processing offline clip: {e}")
          time.sleep(5)
        time.sleep(min(1.0, self.__chunk_duration_seconds))
        continue

      # Real clip is waiting (either pending retry or newly queued in self.__fifo)
      idle_since = None
      suppress_manual_until = 0.0
      self.__idle_resync_event.clear()

      if time.monotonic() < manual_off_until:
        self.__external_disable_event.clear()
        if fifo_fp is not None:
          fifo_fp = _close_fp(fifo_fp)
        stream_active = False
        self._write_stream_state(False, _queued_total(pending_item), True)
        _sleep_interruptible(min(1.0, self.__idle_poll_interval), break_on_enable=True)
        continue

      if pending_item is None:
        try:
          pending_item = self.__fifo.get(timeout=1)
          self.__fifo.task_done()
        except queue.Empty:
          continue

      segment, clip_file, clip_bytes, callback = pending_item

      if self.__manage_preroll and not stream_active:
        self.__external_disable_event.clear()
        if self.__on_stream_start is not None:
          try:
            self.__on_stream_start()
          except Exception as e:
            logger.error(f"Error in on_stream_start callback: {e}")
        if fifo_fp is None:
          fifo_fp = self._wait_open_fifo_for_stream() if self.__on_demand else open(self.__fifo_path, "wb")
        if fifo_fp is not None:
          fifo_fp = self._run_preroll(fifo_fp)
        if fifo_fp is None:
          if self.__external_disable_event.is_set():
            self.__external_disable_event.clear()
            suppress_manual_until = time.monotonic() + self.__idle_disconnect_grace_s
            manual_off_until = time.monotonic() + self.__manual_off_cooldown_s
            logger.info("Camera manually disabled during wake pre-roll; paused clip resume.")
            self._write_stream_state(False, _queued_total(pending_item), True)
            continue
          self._write_stream_state(False, _queued_total(pending_item), False)
          _sleep_interruptible(5.0, break_on_enable=True)
          continue
        stream_active = True
      elif fifo_fp is None:
        try:
          fifo_fp = self._wait_open_fifo_for_stream() if self.__on_demand else open(self.__fifo_path, "wb")
        except Exception as e:
          logger.error(f"Error opening FIFO {self.__fifo_path}: {e}")
          fifo_fp = None
        if fifo_fp is None:
          stream_active = False
          self._write_stream_state(False, _queued_total(pending_item), False)
          _sleep_interruptible(2.0, break_on_enable=True)
          continue

      self._write_stream_state(True, _queued_total(pending_item), False)
      if clip_file is not None:
        logger.info(f"Streaming clip: {path.basename(clip_file)}")

      try:
        status = self._write_bytes_interruptible(fifo_fp, clip_bytes)
        if status == 'external_off':
          self.__external_disable_event.clear()
          fifo_fp = _close_fp(fifo_fp)
          stream_active = False
          suppress_manual_until = time.monotonic() + self.__idle_disconnect_grace_s
          manual_off_until = time.monotonic() + self.__manual_off_cooldown_s
          logger.info("Camera manually disabled mid-clip; closed FIFO immediately and paused clip resume.")
          self._write_stream_state(False, _queued_total(pending_item), True)
          continue
        if status == 'stopped':
          break
      except BrokenPipeError:
        fifo_fp = _close_fp(fifo_fp)
        stream_active = False
        if self.__external_disable_event.is_set():
          self.__external_disable_event.clear()
          suppress_manual_until = time.monotonic() + self.__idle_disconnect_grace_s
          manual_off_until = time.monotonic() + self.__manual_off_cooldown_s
          logger.info("Camera manually disabled mid-clip (pipe closed); paused clip resume.")
          self._write_stream_state(False, _queued_total(pending_item), True)
          continue
        logger.warning(f"Broken pipe while writing to {self.__fifo_path}. Reopening...")
        self._write_stream_state(False, _queued_total(pending_item), False)
        _sleep_interruptible(2.0, break_on_enable=True)
        continue
      except Exception as e:
        logger.error(f"Error writing clip bytes to FIFO: {e}")
        _sleep_interruptible(1.0)
        continue

      if clip_file is not None:
        logger.debug(f"Finished streaming: {path.basename(clip_file)}")
      self.__callback_fifo.put((segment, clip_file, callback))
      pending_item = None
      self._write_stream_state(True, _queued_total(pending_item), False)

    # Cleanup on exit
    _close_fp(fifo_fp)
    self._write_stream_state(False, 0, False)

  def __ProcessCallback(self):
    def _handle_done(segment, clip_file, callback):
      if callback is not None:
        try:
          callback()
        except Exception as e:
          logger.error(f"Error in callback for {clip_file}: {e}")

      if segment is not None and self.__mark_segment_processed_func is not None:
        try:
          self.__mark_segment_processed_func(segment)
        except Exception as e:
          logger.error(f"Error marking segment processed for {segment}: {e}")

      if self.__delete_clips and clip_file is not None:
        if clip_file != self.__loading_clip_path and clip_file != self.__offline_clip_bytes_source:
          try:
            if os.path.exists(clip_file):
              os.remove(clip_file)
              logger.debug(f"Deleted clip file: {clip_file}")
          except OSError as e:
            logger.error(f"Error deleting clip file {clip_file}: {e}")

    while self.__run:
      try:
        segment, clip_file, callback = self.__callback_fifo.get(timeout=0.5)
      except queue.Empty:
        continue
      _handle_done(segment, clip_file, callback)
      self.__callback_fifo.task_done()

    # Drain any already-finished clips quickly on shutdown so SQLite stays accurate.
    while True:
      try:
        segment, clip_file, callback = self.__callback_fifo.get_nowait()
      except queue.Empty:
        break
      _handle_done(segment, clip_file, callback)
      self.__callback_fifo.task_done()

  def __Watchdog(self):
    while self.__run:
      for _ in range(30):
        if not self.__run:
          return
        time.sleep(1)
      if not self.Alive():
        logger.error("ClipsFifo watchdog triggered. One or more threads are not alive.")
        self.Stop()
        break

  def Length(self) -> int:
    return self.__fifo.qsize()

  def Stop(self):
    self.__run = False
    # Signal threads to stop and join without deadlocking on queued items (e.g. SIGTERM/hibernation).
    logger.info("Stopping ClipsFifo threads...")
    self.__t0.join(timeout=5)
    self.__t1.join(timeout=5)
    self.__t2.join(timeout=5)
    self.__watchdog.join(timeout=5)
    self._write_stream_state(False, 0, False)

    if self.__t0.is_alive():
        logger.warning("FifoSetupThread did not terminate cleanly.")
    if self.__t1.is_alive():
        logger.warning("FifoProcessThread did not terminate cleanly.")
    if self.__t2.is_alive():
        logger.warning("FifoCallbackThread did not terminate cleanly.")
    if self.__watchdog.is_alive():
        logger.warning("FifoWatchdog did not terminate cleanly.")
    logger.info("ClipsFifo stopped.")

  def Alive(self) -> bool:
    return self.__t0.is_alive() and self.__t1.is_alive() and self.__t2.is_alive()

# Make a dummy CommaDatabase and WriteTextVideo for testing or if not provided
class DummyCommaDatabase:
  def mark_segment_processed(self, segment):
    logger.info(f"DummyCommaDatabase: Marked segment processed: {segment.unique_name()}")

def dummy_write_text_video(input_video: str, output_video: str, timestamp: str, segment):
  logger.info(f"DummyWriteTextVideo: Input: {input_video}, Output: {output_video}, Timestamp: {timestamp}, Segment: {segment.unique_name()}")
  # Simulate creation of a text video by copying the input to output
  try:
      import shutil
      shutil.copyfile(input_video, output_video)
  except FileNotFoundError:
      logger.error(f"DummyWriteTextVideo: Input video not found: {input_video}")
  except Exception as e:
      logger.error(f"DummyWriteTextVideo: Error copying file: {e}")

if __name__ == '__main__':
    # Example usage for testing the generic ClipsFifo
    logging.basicConfig(level=logging.DEBUG, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

    # Create dummy files for testing
    temp_dir = "/tmp/fifo_test"
    os.makedirs(temp_dir, exist_ok=True)
    test_fifo_path = os.path.join(temp_dir, "test.fifo")
    test_loading_clip = os.path.join(temp_dir, "loading.ts")
    test_offline_clip = os.path.join(temp_dir, "offline.ts")
    test_clip1 = os.path.join(temp_dir, "clip1.ts")
    test_clip2 = os.path.join(temp_dir, "clip2.ts")

    with open(test_loading_clip, "w") as f: f.write("loading content")
    with open(test_offline_clip, "w") as f: f.write("offline content")
    with open(test_clip1, "w") as f: f.write("clip1 content")
    with open(test_clip2, "w") as f: f.write("clip2 content")

    try:
        os.mkfifo(test_fifo_path)
    except FileExistsError:
        pass # Already exists

    # Create an instance of ClipsFifo
    fifo = ClipsFifo(
        fifo_path=test_fifo_path,
        loading_clip_path=test_loading_clip,
        offline_clip_bytes_source=test_offline_clip, # Pass path for offline clip
        delete_clips=True,
        write_timestamps=True,
        write_text_video_func=dummy_write_text_video,
        mark_segment_processed_func=DummyCommaDatabase().mark_segment_processed,
        segment_dataclass=GenericSegment
    )

    # Simulate adding clips
    segment1 = GenericSegment("route_A", 0, 1678886400000, 1678886430000, "url_A")
    segment2 = GenericSegment("route_B", 1, 1678886460000, 1678886490000, "url_B")

    fifo.AddClip(segment1, test_clip1)
    fifo.AddClip(segment2, test_clip2)

    # Simulate a reader for the FIFO
    def fifo_reader():
        logger.info("FIFO Reader: Starting...")
        with open(test_fifo_path, "rb") as f:
            while fifo.Alive():
                content = f.read(1024) # Read in chunks
                if content:
                    logger.info(f"FIFO Reader: Read {len(content)} bytes.")
                else:
                    logger.info("FIFO Reader: No more content. Waiting...")
                time.sleep(0.1)
        logger.info("FIFO Reader: Exiting.")

    reader_thread = threading.Thread(target=fifo_reader, name="FifoReaderThread")
    reader_thread.start()

    # Let it run for a while
    time.sleep(10)

    # Stop the fifo
    fifo.Stop()
    reader_thread.join()

    # Clean up dummy files
    os.remove(test_loading_clip)
    os.remove(test_offline_clip)
    # The actual clips should be deleted by the fifo itself
    os.remove(test_clip1)
    os.remove(test_clip2)
    os.remove(test_fifo_path)
    os.rmdir(temp_dir)
    logger.info("Test finished and cleaned up.")
