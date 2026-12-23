import traceback
import requests
from requests.adapters import HTTPAdapter, Retry
import json
from datetime import datetime,timedelta,timezone,UTC
import sqlite3
import re
import urllib.request
from os import path
import pathlib
import os
import signal
import time
import subprocess
import threading
import queue
import logging
from logging.handlers import RotatingFileHandler
from dataclasses import dataclass 
import sys
import shutil
from timezonefinder import TimezoneFinder
from fifo_streamer import ClipsFifo, GenericSegment

from comma_auth import CommaAuth
import tempfile
from comma_api import make_api_request, DONGLE_ID, auth, get_config, api_session, API_BASE_URL, get_location_cache_file
from frigate_control import FrigateController
from status_card import StatusCardRenderer

# CONFIGS (with ENV / config.conf overrides via comma_api)
WRITE_TIMESTAMPS = get_config('WRITE_TIMESTAMPS', True, type=bool)
UPSCALE_VIDEO = get_config('UPSCALE_VIDEO', True, type=bool)
VIDEO_DENOISE_MODE = str(get_config('VIDEO_DENOISE_MODE', 'auto')).strip().lower()
UPSCALE_SHARPEN_STRENGTH = get_config('UPSCALE_SHARPEN_STRENGTH', '0.5')
UPSCALE_WIDTH = get_config('UPSCALE_WIDTH', 1052, type=int)
UPSCALE_HEIGHT = get_config('UPSCALE_HEIGHT', 660, type=int)
DEWARP_FISHEYE = get_config('DEWARP_FISHEYE', False, type=bool)
DEWARP_FOV = get_config('DEWARP_FOV', '100')
DEWARP_FOV_MAP = {
  '90': (90, 61),
  '100': (100, 68),
  '105': (105, 71),
  '110': (110, 74),
}
IDLE_STREAM_MODE = str(get_config('IDLE_STREAM_MODE', 'always_on')).strip().lower()
DYNAMIC_OFFLINE_CARD = get_config('DYNAMIC_OFFLINE_CARD', True, type=bool)
FRIGATE_MQTT_PREFIX = get_config('FRIGATE_MQTT_PREFIX', 'frigate')
FRIGATE_CAMERA_NAME = get_config('FRIGATE_CAMERA_NAME', 'comma_dashcam')
FRIGATE_PREROLL_SECONDS = get_config('FRIGATE_PREROLL_SECONDS', 6, type=int)
FRIGATE_TAIL_SECONDS = get_config('FRIGATE_TAIL_SECONDS', 15, type=int)
MQTT_HOST = get_config('MQTT_HOST', 'localhost')
MQTT_PORT = get_config('MQTT_PORT', 1883, type=int)
MQTT_USER = get_config('MQTT_USER', None)
MQTT_PASS = get_config('MQTT_PASSWORD', None)
DELETE_CLIPS = get_config('DELETE_CLIPS', True, type=bool)
LOG_LEVEL_STR = get_config('LOG_LEVEL', 'INFO')
LOG_LEVEL = getattr(logging, LOG_LEVEL_STR.upper(), logging.INFO)
CHECK_DATABASE = get_config('CHECK_DATABASE', True, type=bool)
STOP_AT_FIRST_PROCESSED = get_config('STOP_AT_FIRST_PROCESSED', True, type=bool)
END_TIMEDELTA = timedelta(minutes=get_config('END_TIMEDELTA_MINUTES', 2, type=int))
TIME_RANGE = timedelta(days=get_config('TIME_RANGE_DAYS', 3, type=int))

HTTP_REQUEST_RETRIES = get_config('HTTP_REQUEST_RETRIES', 10, type=int)
DATABASE_PATH = get_config('DATABASE_PATH', '/config/comma_downloads.db')
FIFO_PATH = get_config('FIFO_PATH', '/dev/shm/new_clip.fifo')
DOWNLOAD_PATH = get_config('DOWNLOAD_PATH', '/dev/shm/dashcam/clips')
FFMPEG_PATH = get_config('FFMPEG_PATH', '/usr/bin/ffmpeg')
FFPROBE_PATH = get_config('FFPROBE_PATH', None)
FONT_PATH = get_config('FONT_PATH', '/usr/share/fonts/roboto/Roboto-Thin.ttf')
FONT_SIZE = get_config('FONT_SIZE', 12, type=int)
_root_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_default_loading = os.path.join(_root_dir, 'assets', 'loading.ts') if os.path.exists(os.path.join(_root_dir, 'assets', 'loading.ts')) else '/app/assets/loading.ts'
_default_offline = os.path.join(_root_dir, 'assets', 'offline.ts') if os.path.exists(os.path.join(_root_dir, 'assets', 'offline.ts')) else '/app/assets/offline.ts'

LOADING_PATH = get_config('LOADING_PATH', _default_loading)
OFFLINE_PATH = get_config('OFFLINE_PATH', _default_offline)

# Initialize logging globally
_log_handlers = [logging.StreamHandler()]
if os.path.isdir('/app') and os.access('/app', os.W_OK):
  _log_handlers.insert(0, RotatingFileHandler(filename="/app/comma_download.log", maxBytes=1024*1024))

logging.basicConfig(
  format='[%(asctime)s] [%(name)s] %(message)s',
  datefmt='%m/%d/%Y %I:%M:%S %p',
  level=LOG_LEVEL,
  handlers=_log_handlers)

# Helper to get logger
logger = logging.getLogger('downloader')

tf = TimezoneFinder()

epoch = datetime.fromtimestamp(0, timezone.utc)


@dataclass
class Segment:
  route_name: str
  segment_num: int
  start_time: int
  end_time: int
  download_url: str
  timezone: str = "UTC"

  def unique_name(self):
    return self.route_name + "-" + str(self.segment_num)


def _get_validated_cas_strength() -> str:
  try:
    val = float(str(UPSCALE_SHARPEN_STRENGTH).strip())
    if 0.0 <= val <= 1.0:
      return str(UPSCALE_SHARPEN_STRENGTH).strip()
  except (ValueError, TypeError):
    pass
  return "0.5"


def _get_validated_denoise_mode() -> str:
  mode = str(VIDEO_DENOISE_MODE).strip().lower()
  if mode in ('auto', 'off', 'on'):
    return mode
  return 'auto'


def _resolve_ffprobe_path() -> str:
  if FFPROBE_PATH:
    return str(FFPROBE_PATH).strip()
  if FFMPEG_PATH:
    ffmpeg_dir = os.path.dirname(str(FFMPEG_PATH).strip())
    if ffmpeg_dir:
      candidate = os.path.join(ffmpeg_dir, 'ffprobe')
      if os.path.isfile(candidate):
        return candidate
  return 'ffprobe'


def probe_video_resolution(video_path: str) -> tuple[int | None, int | None]:
  """Probe input video width and height via ffprobe; returns (None, None) on failure."""
  if not video_path or not os.path.isfile(video_path):
    return (None, None)
  cmd = [
    _resolve_ffprobe_path(),
    "-v", "error",
    "-select_streams", "v:0",
    "-show_entries", "stream=width,height",
    "-of", "csv=p=0:s=x",
    video_path,
  ]
  try:
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
    if res.returncode != 0:
      return (None, None)
    for line in (res.stdout or "").splitlines():
      line = line.strip()
      if "x" in line:
        w_str, h_str = line.split("x", 1)
        w, h = int(w_str.strip()), int(h_str.strip())
        if w > 0 and h > 0:
          return (w, h)
  except (OSError, ValueError, subprocess.TimeoutExpired) as e:
    logger.debug(f"ffprobe resolution check failed for {video_path}: {e}")
  return (None, None)


def _build_dewarp_filter(target_w: int | None = None, target_h: int | None = None) -> str:
  h_fov, v_fov = DEWARP_FOV_MAP.get(str(DEWARP_FOV).strip(), DEWARP_FOV_MAP['100'])
  base = f"v360=input=fisheye:output=flat:ih_fov=130:iv_fov=85:h_fov={h_fov}:v_fov={v_fov}"
  if target_w and target_h:
    return f"{base}:w={target_w}:h={target_h}"
  return base


def prepare_upscaled_asset(src_path: str, dst_path: str, max_duration: int | None = None) -> str:
  """Pre-scales loading/offline fallback assets to 1052x660 H.264 (and optionally trims duration)."""
  if (not UPSCALE_VIDEO and max_duration is None) or not src_path or not os.path.isfile(src_path):
    return src_path

  dst_dir = os.path.dirname(os.path.abspath(dst_path))
  if dst_dir:
    os.makedirs(dst_dir, exist_ok=True)

  cmd = [
    FFMPEG_PATH,
    "-loglevel", "error",
    "-nostats",
    "-y",
    "-i", src_path,
  ]
  if max_duration is not None and max_duration > 0:
    cmd.extend(["-t", str(max_duration)])
  if UPSCALE_VIDEO:
    cmd.extend(["-vf", f"scale={UPSCALE_WIDTH}:{UPSCALE_HEIGHT}:flags=lanczos"])
  cmd.extend([
    "-c:v", "libx264",
    "-preset", "veryfast",
    "-crf", "18",
    "-bf", "0",
    "-pix_fmt", "yuv420p",
    "-profile:v", "high",
    "-r", "20",
    "-g", "20",
    "-x264-params", "repeat-headers=1:scenecut=0",
    "-an",
    "-f", "mpegts",
    dst_path,
  ])
  ret = subprocess.call(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
  if ret == 0 and os.path.isfile(dst_path):
    return dst_path

  logger.error(f"ffmpeg prepare_upscaled_asset exited with code {ret} for {src_path}; using original asset.")
  return src_path


def WriteTextVideo(input_video: str, output_video: str, timestamp: str, segment: Segment):

  in_w, in_h = probe_video_resolution(input_video)
  filters = []
  if UPSCALE_VIDEO:
    sharpen = _get_validated_cas_strength()
    denoise_mode = _get_validated_denoise_mode()
    needs_upscale = (in_w is None or in_h is None or in_w < UPSCALE_WIDTH or in_h < UPSCALE_HEIGHT)
    apply_denoise = (denoise_mode == 'on') or (denoise_mode == 'auto' and needs_upscale)
    if apply_denoise:
      filters.extend([
        "deblock=filter=weak:block=4",
        "hqdn3d=1.5:1.5:4:4",
      ])
    if DEWARP_FISHEYE:
      filters.append(_build_dewarp_filter(UPSCALE_WIDTH, UPSCALE_HEIGHT))
    elif needs_upscale:
      filters.append(f"scale={UPSCALE_WIDTH}:{UPSCALE_HEIGHT}:flags=lanczos")
    if float(sharpen) > 0.0:
      filters.append(f"cas={sharpen}")
    out_w = max(in_w or 0, UPSCALE_WIDTH)
    if out_w >= 1400:
      effective_font_size = FONT_SIZE * 3
      box_border = 10
    else:
      effective_font_size = FONT_SIZE * 2
      box_border = 8
    in_res_str = f"{in_w}x{in_h}" if in_w and in_h else "unknown"
    logger.info(
      f"Processing clip {segment.unique_name()} "
      f"(input={in_res_str}, target={UPSCALE_WIDTH}x{UPSCALE_HEIGHT}, "
      f"denoise={apply_denoise} [{denoise_mode}], "
      f"scale={needs_upscale and not DEWARP_FISHEYE}, cas={sharpen})"
    )
  else:
    if DEWARP_FISHEYE:
      filters.append(_build_dewarp_filter())
    if in_w is not None and in_w >= 1400:
      effective_font_size = FONT_SIZE * 3
      box_border = 10
    elif in_w is not None and in_w >= 900:
      effective_font_size = FONT_SIZE * 2
      box_border = 8
    else:
      effective_font_size = FONT_SIZE
      box_border = 5

  if WRITE_TIMESTAMPS:
    segment_str = segment.unique_name().replace('|','-')
    drawtext_timestamp = f"drawtext=fontfile={FONT_PATH}:text='{timestamp}':fontcolor=white:fontsize={effective_font_size}:box=1:boxcolor=black@0.2:boxborderw={box_border}:x=(w-text_w)-3:y=(h-text_h)-5"
    drawtext_segment = f"drawtext=fontfile={FONT_PATH}:text='{segment_str}':fontcolor=white:fontsize={effective_font_size}:box=1:boxcolor=black@0.2:boxborderw={box_border}:x=3:y=(h-text_h)-5"
    filters.extend([drawtext_timestamp, drawtext_segment])

  cmd = [
    FFMPEG_PATH,
    "-loglevel", "error",
    "-nostats",
    "-y",
    "-i",
    input_video,
  ]
  if filters:
    cmd.extend(["-vf", ",".join(filters)])
  cmd.extend([
    "-c:v", "libx264",
    "-preset", "fast",
    "-crf", "14",
    "-bf", "0",
    "-pix_fmt", "yuv420p",
    "-profile:v", "high",
    "-r", "20",
    "-g", "20",
    "-x264-params", "repeat-headers=1:scenecut=0:deblock=-1,-1:aq-mode=2",
    "-an",
    "-f", "mpegts",
    output_video,
  ])
  ret = subprocess.call(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
  if ret != 0:
    logger.error(f"ffmpeg WriteTextVideo exited with code {ret} for {input_video}")

class CommaDatabase:
  def __init__(self):
    self.db = sqlite3.connect(DATABASE_PATH, check_same_thread=False)
    self.lock = threading.RLock()

  def close(self):
    self.db.close()

  def __get_static_url(self, url):
    return re.sub(r'\?.+', '', url)

  def exists(self):
    with self.lock:
      res = self.db.execute("""
        SELECT name FROM sqlite_master WHERE type='table' AND name='comma_clips';
  """)
      exists = res.fetchone() is not None
      return exists

  def create(self):
    with self.lock:
      if self.exists():
        return
      self.db.execute("""
        CREATE TABLE comma_clips(url TEXT PRIMARY KEY, date INTEGER, processed INTEGER)
      """)
      self.db.execute("CREATE INDEX IF NOT EXISTS idx_date ON comma_clips(date)")
      self.db.commit()

  def add_segment(self, segment: Segment):
    time_now = unix_time_millis(datetime.now(UTC))
  
    rows = [
      (segment.unique_name(), segment.start_time, 0)
    ]
    with self.lock:
      self.db.executemany(
        "INSERT INTO comma_clips VALUES(?,?,?)", rows)
      self.db.commit()

  def mark_segment_processed(self, segment: Segment):
    params = (1,segment.unique_name(),)
    with self.lock:
      self.db.execute("UPDATE comma_clips SET processed = ? WHERE url = ?", params)
      self.db.commit()

  def segment_exists(self, segment: Segment):
    params = (segment.unique_name(),)
    with self.lock:
      res = self.db.execute("SELECT * FROM comma_clips WHERE url = ?", params)
      exists = res.fetchone() is not None
      return exists

  def cleanup_unprocessed(self):
    with self.lock:
      res = self.db.execute("DELETE FROM comma_clips WHERE processed = 0")
      self.db.commit()

  def cleanup(self):
    cleanup_date = datetime.now(UTC) - timedelta(days=4)
    params = (unix_time_millis(cleanup_date),)
    with self.lock:
      res = self.db.execute("DELETE FROM comma_clips WHERE date < ?", params)
      self.db.commit()

  def print(self):
    with self.lock:
      for row in self.db.execute("SELECT * FROM comma_clips ORDER BY date"):
        print(row)



def unix_time_millis(dt):
  return round((dt - epoch).total_seconds() * 1000.0)

def GetSegments(start_time=None, end_time=None, check_db=CHECK_DATABASE, db_instance=None):
  start_millis = 0
  if start_time is not None:
    start_millis = unix_time_millis(start_time)

  end_millis = unix_time_millis(datetime.now(UTC))
  if end_time is not None:
    end_millis = unix_time_millis(end_time)

  logger.debug(f"Searching for segments from {start_millis} to {end_millis}...")

  url = f"{API_BASE_URL}/v1/devices/{DONGLE_ID}/routes_segments?start={start_millis}&end={end_millis}"
  
  try:
    routes_data = make_api_request(url)
  except Exception:
    # Error logged by make_api_request
    return []

  if not routes_data:
    return []

  segments = []
  db = db_instance if db_instance else CommaDatabase()
  
  try:
    for route in routes_data:
      route_name = route['fullname']
      
      # Determine timezone based on GPS
      route_timezone = "UTC"
      start_lat = route.get('start_lat')
      start_lng = route.get('start_lng')
      if start_lat is not None and start_lng is not None:
        try:
          tz_name = tf.timezone_at(lng=start_lng, lat=start_lat)
          if tz_name:
            route_timezone = tz_name
        except Exception as e:
          logger.warning(f"Error determining timezone for route {route_name} at {start_lat}, {start_lng}: {e}")

      seg_numbers = route.get('segment_numbers') or []
      seg_starts = route.get('segment_start_times') or []
      seg_ends = route.get('segment_end_times') or []
      seg_index_map = {seg_num: idx for idx, seg_num in enumerate(seg_numbers)}

      # Find which specific segments in this route are missing from DB
      new_segment_indices = []
      for i in seg_numbers:
        s_check = Segment(route_name, i, -1, -1, "", route_timezone)
        if not db.segment_exists(s_check):
          new_segment_indices.append(i)
      
      if not new_segment_indices:
        logger.debug(f"All segments for route {route_name} already exist in DB. Skipping.")
        continue

      logger.debug(f"Found {len(new_segment_indices)} new segments in route {route_name}. Getting URLs...")
      download_urls = GetSegmentDownloadUrls(route_name)

      for i in new_segment_indices:
        if i in download_urls:
          pos = seg_index_map[i]
          segment_start_time = (
            seg_starts[pos] if pos < len(seg_starts) else route.get('start_time_utc_millis', 0)
          )
          segment_end_time = (
            seg_ends[pos] if pos < len(seg_ends) else route.get('end_time_utc_millis', 0)
          )

          if segment_end_time > end_millis:
            continue

          segments.append(
            Segment(route_name,
                    i,
                    segment_start_time,
                    segment_end_time,
                    download_urls[i],
                    route_timezone))
  finally:
    if not db_instance:
      db.close()
  
  if len(segments) > 0:
    logger.info(f"Found {len(segments)} new segments between {start_millis} and {end_millis}.")
  else:
    logger.debug(f"No new segments found (Poll range: {start_millis} - {end_millis}).")

  return sorted(segments, key=lambda x: x.start_time)

def GetSegmentDownloadUrls(route_fullname):
  url = f"{API_BASE_URL}/v1/route/{route_fullname}/files"
  
  try:
    files_data = make_api_request(url)
  except Exception:
    return {}

  if not files_data:
    return {}

  urls = {}
  for download_url in files_data.get('qcameras', []):
    logger.debug(f"Found qcamera URL: {download_url}")
    
    match = re.search(r'(?:--|/)(\d+)(?:--|/)qcamera\.ts', download_url)
    if match:
      segment_index = int(match.group(1))
      logger.debug(f"Parsed segment index {segment_index} from URL")
      urls[segment_index] = download_url
    else:
      logger.warning(f"Could not parse segment index from URL: {download_url}")

  return urls

def DownloadSegment(segment):
  invalid = '<>:"/\\|?* '
  filename = segment.unique_name()+".ts"
  for char in invalid:
    filename = filename.replace(char, '')

  logger.info(f"Downloading segment: {filename}")
  dest_path = path.join(DOWNLOAD_PATH, filename)
  
  try:
    # Use the session for downloads to benefit from retries and connection pooling.
    # Comma download URLs are typically pre-signed and don't require the Authorization header,
    # but the session will handle it if it's there (or we could strip it).
    response = api_session.get(segment.download_url, stream=True, timeout=60)
    response.raise_for_status()
    
    with open(dest_path, 'wb') as f:
        for chunk in response.iter_content(chunk_size=8192):
            if chunk:
                f.write(chunk)
    return dest_path
  except Exception as e:
    logger.error(f"Failed to download segment {filename}: {e}")
    if path.exists(dest_path):
        try:
            os.remove(dest_path)
        except Exception:
            pass
    return None

def main():
  db = None
  shutdown_event = threading.Event()

  def _handle_shutdown(signum, _frame):
    logger.info(f"Received signal {signum}; initiating clean shutdown...")
    shutdown_event.set()

  for _sig in (signal.SIGTERM, signal.SIGINT):
    try:
      signal.signal(_sig, _handle_shutdown)
    except (ValueError, OSError):
      pass

  try:
    logger.info(
        f"Starting comma_download.py (API: {API_BASE_URL}, upscale={UPSCALE_VIDEO}, "
        f"denoise={VIDEO_DENOISE_MODE}, cas={UPSCALE_SHARPEN_STRENGTH}, "
        f"dewarp={DEWARP_FISHEYE}, dewarp_fov={DEWARP_FOV}, "
        f"idle_mode={IDLE_STREAM_MODE}, dynamic_card={DYNAMIC_OFFLINE_CARD})"
    )
    db = CommaDatabase()
    db.create()
    db.cleanup_unprocessed()
    if os.path.isdir(DOWNLOAD_PATH):
      removed_orphans = 0
      for entry in os.listdir(DOWNLOAD_PATH):
        if entry.endswith('.ts'):
          try:
            os.remove(os.path.join(DOWNLOAD_PATH, entry))
            removed_orphans += 1
          except OSError:
            pass
      if removed_orphans:
        logger.info(f"Removed {removed_orphans} orphaned clip file(s) from {DOWNLOAD_PATH} on startup.")
    asset_cache_dir = '/dev/shm/dashcam' if os.path.isdir('/dev/shm') else tempfile.gettempdir()
    loading_dst = f'loading_{UPSCALE_WIDTH}x{UPSCALE_HEIGHT}.ts' if UPSCALE_VIDEO else 'loading.ts'
    active_loading_path = prepare_upscaled_asset(LOADING_PATH, os.path.join(asset_cache_dir, loading_dst))
    offline_dst = f'offline_{UPSCALE_WIDTH}x{UPSCALE_HEIGHT}_2s.ts' if UPSCALE_VIDEO else 'offline_2s.ts'
    active_offline_path = prepare_upscaled_asset(OFFLINE_PATH, os.path.join(asset_cache_dir, offline_dst), max_duration=2)

    card_w, card_h = (UPSCALE_WIDTH, UPSCALE_HEIGHT) if UPSCALE_VIDEO else (526, 330)
    status_card = StatusCardRenderer(
        width=card_w,
        height=card_h,
        location_cache_path=get_location_cache_file(),
        fallback_clip_path=active_offline_path,
        ffmpeg_path=FFMPEG_PATH,
        font_path=FONT_PATH,
        cache_dir=asset_cache_dir,
        dynamic_enabled=DYNAMIC_OFFLINE_CARD,
        duration_s=2,
    )
    frigate_ctrl = FrigateController(
        mode=IDLE_STREAM_MODE,
        mqtt_host=MQTT_HOST,
        mqtt_port=MQTT_PORT,
        mqtt_user=MQTT_USER,
        mqtt_password=MQTT_PASS,
        topic_prefix=FRIGATE_MQTT_PREFIX,
        camera_name=FRIGATE_CAMERA_NAME,
    )
    if IDLE_STREAM_MODE in ('frigate_auto_disable', 'frigate_record_pause'):
      frigate_ctrl.deactivate_after_stream(max_attempts=12, retry_delay=5.0)

    on_demand_mode = (IDLE_STREAM_MODE == 'frigate_auto_disable')
    fifo = ClipsFifo(
        fifo_path=FIFO_PATH,
        loading_clip_path=active_loading_path,
        offline_clip_bytes_source=active_offline_path,
        delete_clips=DELETE_CLIPS,
        write_timestamps=(WRITE_TIMESTAMPS or UPSCALE_VIDEO or DEWARP_FISHEYE),
        write_text_video_func=WriteTextVideo,
        mark_segment_processed_func=db.mark_segment_processed,
        segment_dataclass=Segment,
        on_demand=on_demand_mode,
        on_stream_start=frigate_ctrl.activate_for_stream if IDLE_STREAM_MODE != 'always_on' else None,
        on_stream_idle=frigate_ctrl.deactivate_after_stream if IDLE_STREAM_MODE != 'always_on' else None,
        is_reader_ready_func=frigate_ctrl.is_reader_ready if IDLE_STREAM_MODE != 'always_on' else None,
        offline_bytes_provider=status_card.get_bytes,
        preroll_seconds=FRIGATE_PREROLL_SECONDS,
        tail_seconds=FRIGATE_TAIL_SECONDS,
        initial_idle_grace_s=20.0 if on_demand_mode else 0.0,
        state_file_path=os.path.join(asset_cache_dir, 'stream_state.json'),
    )
    if IDLE_STREAM_MODE != 'always_on':
      frigate_ctrl.start_availability_watcher(
          fifo.request_idle_resync,
          on_camera_enabled_change=fifo.notify_camera_enabled_state,
      )

    end_time = datetime.now(UTC) - END_TIMEDELTA
    start_time = end_time - TIME_RANGE
    latest_segment_time = datetime.now(UTC)
    sleep_s = 30

    while fifo.Alive() and not shutdown_event.is_set():
      try:
        get_segment_time = datetime.now(UTC)
        new_segments = GetSegments(start_time, end_time, db_instance=db)
        
        # Process segments in order
        for segment in new_segments:
          if shutdown_event.is_set():
            break
          # Check again just in case a race condition or crash happened
          if db.segment_exists(segment):
            continue
            
          latest_segment_time = datetime.now(UTC)
          clip = DownloadSegment(segment)
          if clip is None:
              logger.warning(f"Skipping segment {segment.unique_name()} due to download failure.")
              continue
              
          if not fifo.AddClip(segment, clip, None):
            try:
              if os.path.exists(clip):
                os.remove(clip)
            except OSError:
              pass
            break
          db.add_segment(segment)
          
          if datetime.now(UTC) - get_segment_time > timedelta(minutes=45):
            logger.warning(f"Processing loop has been running for 45 minutes, breaking to refresh segment list.")
            break

        # If it's been more than 10min since the last new segment reduce the polling freq to 1min
        if datetime.now(UTC) - latest_segment_time > timedelta(minutes=10):
          logger.debug("No new segments found in 10 minutes. Lowering polling frequency to 1 minute.")
          sleep_s = 60
          db.cleanup()
        else:
          sleep_s = 20
      except Exception as e:
        logger.error(f"Error in polling loop: {e}")
        # traceback.print_exc() # Keep logging but don't exit
        sleep_s = 30 # Default sleep on error
        
      shutdown_event.wait(sleep_s)
      end_time = datetime.now(UTC) - END_TIMEDELTA
      start_time = end_time - TIME_RANGE


  except Exception as e:
    logger.error(f"Critical error in main loop: {e}")
    traceback.print_exc()
  finally:
    logger.info("Shutting down comma_download.py...")
    # Make sure fifo is defined before calling stop in case of early error
    if 'fifo' in locals() and fifo.Alive():
        fifo.Stop()
    else:
        logger.debug("FIFO was not initialized or not alive during shutdown.")
    if 'frigate_ctrl' in locals():
        frigate_ctrl.stop_availability_watcher()
    
    if db:
        db.close()

  return 0

if __name__ == '__main__':
    sys.exit(main())
