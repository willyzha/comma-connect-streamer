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
from comma_api import make_api_request, DONGLE_ID, auth, get_config, api_session, API_BASE_URL

# CONFIGS (with ENV / config.conf overrides via comma_api)
WRITE_TIMESTAMPS = get_config('WRITE_TIMESTAMPS', True, type=bool)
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


def WriteTextVideo(input_video: str, output_video: str, timestamp: str, segment: Segment):

  segment_str = segment.unique_name().replace('|','-')
  drawtext_timestamp = f"drawtext=fontfile={FONT_PATH}:text='{timestamp}':fontcolor=white:fontsize={FONT_SIZE}:box=1:boxcolor=black@0.2:boxborderw=5:x=(w-text_w)-3:y=(h-text_h)-5"
  drawtext_segment = f"drawtext=fontfile={FONT_PATH}:text='{segment_str}':fontcolor=white:fontsize={FONT_SIZE}:box=1:boxcolor=black@0.2:boxborderw=5:x=3:y=(h-text_h)-5"

  cmd = [
    FFMPEG_PATH,
    "-loglevel", "error",
    "-nostats",
    "-y",
    "-i",
    input_video,
    "-vf",
    f"[in]{drawtext_timestamp},{drawtext_segment}[out]",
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
    output_video]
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
  try:
    logger.info(f"Starting comma_download.py (API: {API_BASE_URL})")
    db = CommaDatabase()
    db.create()
    db.cleanup_unprocessed()
    fifo = ClipsFifo(
        fifo_path=FIFO_PATH,
        loading_clip_path=LOADING_PATH,
        offline_clip_bytes_source=OFFLINE_PATH,
        delete_clips=DELETE_CLIPS,
        write_timestamps=WRITE_TIMESTAMPS,
        write_text_video_func=WriteTextVideo,
        mark_segment_processed_func=db.mark_segment_processed,
        segment_dataclass=Segment
    )

    end_time = datetime.now(UTC) - END_TIMEDELTA
    start_time = end_time - TIME_RANGE
    latest_segment_time = datetime.now(UTC)
    sleep_s = 30

    while fifo.Alive():
      try:
        get_segment_time = datetime.now(UTC)
        new_segments = GetSegments(start_time, end_time, db_instance=db)
        
        # Process segments in order
        for segment in new_segments:
          # Check again just in case a race condition or crash happened
          if db.segment_exists(segment):
            continue
            
          latest_segment_time = datetime.now(UTC)
          clip = DownloadSegment(segment)
          if clip is None:
              logger.warning(f"Skipping segment {segment.unique_name()} due to download failure.")
              continue
              
          fifo.AddClip(segment, clip, None)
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
        
      time.sleep(sleep_s)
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
    
    if db:
        db.close()

  return 0

if __name__ == '__main__':
    sys.exit(main())
