import requests
from requests.adapters import HTTPAdapter, Retry
import logging
import json
from comma_auth import CommaAuth, DEFAULT_API_URL, is_official_comma_api
from config_manager import CONFIG_CANDIDATES, PLACEHOLDERS, get_config, is_valid_val
import os
import time
import math
from datetime import datetime, timezone

DONGLE_ID = get_config('COMMA_DONGLE_ID', 'your_dongle_id_here')
HTTP_REQUEST_RETRIES = get_config('HTTP_REQUEST_RETRIES', 10, type=int)


def derive_athena_url(api_url: str) -> str:
    """Derives the Athena JSON-RPC base URL from an API base URL."""
    if is_official_comma_api(api_url):
        return 'https://athena.comma.ai'
    return f"{api_url.rstrip('/')}/ws"


def get_default_jwt_cache_path():
    """Returns a writable default path for the JWT cache, preferring /config on Unraid/Docker."""
    candidates = [
        '/config/jwt.cache',
        os.path.join(os.getcwd(), 'config', 'jwt.cache'),
        os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'config', 'jwt.cache'),
        os.path.join(os.getcwd(), 'jwt.cache'),
    ]
    for c in candidates:
        d = os.path.dirname(c)
        if os.path.isdir(d) and os.access(d, os.W_OK):
            return c
        if os.path.isfile(c) and os.access(c, os.W_OK):
            return c
    return candidates[0]


API_BASE_URL = get_config('COMMA_API_URL', DEFAULT_API_URL).rstrip('/')
_configured_athena = get_config('COMMA_ATHENA_URL', None)
ATHENA_BASE_URL = _configured_athena.rstrip('/') if _configured_athena else derive_athena_url(API_BASE_URL)
JWT_CACHE_PATH = get_config('JWT_CACHE_PATH', get_default_jwt_cache_path())
_auto_refresh_raw = get_config('JWT_AUTO_REFRESH', None)
JWT_AUTO_REFRESH = (
    (_auto_refresh_raw.lower() in ('true', '1', 't', 'y', 'yes'))
    if _auto_refresh_raw is not None
    else None
)
JWT_REFRESH_THRESHOLD_DAYS = get_config('JWT_REFRESH_THRESHOLD_DAYS', 30, type=int)

# Initialize Auth
auth = CommaAuth(
    jwt_key=get_config('COMMA_JWT_KEY', None),
    github_user=get_config('GITHUB_USER', None),
    github_pass=get_config('GITHUB_PASS', None),
    cache_path=JWT_CACHE_PATH,
    api_url=API_BASE_URL,
    auto_refresh=JWT_AUTO_REFRESH,
    refresh_threshold_days=JWT_REFRESH_THRESHOLD_DAYS,
)

logger = logging.getLogger('comma_api')

api_session = requests.Session()
retries = Retry(total=HTTP_REQUEST_RETRIES,
                backoff_factor=1,
                status_forcelist=[ 500, 502, 503, 504 ])
api_session.mount('https://', HTTPAdapter(max_retries=retries))
api_session.mount('http://', HTTPAdapter(max_retries=retries))

def make_api_request(url, raise_errors=True):
    """Makes an authenticated GET request to the Comma API with robust error handling and auto-refresh."""
    try:
        response = api_session.get(url, headers={'Authorization': auth.token}, timeout=30)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.HTTPError as e:
        status_code = e.response.status_code
        if status_code == 401:
            logger.error("AUTHENTICATION ERROR: Your JWT token is expired or invalid.")
            if auth.handle_401():
                try:
                    # Retry once with the new token
                    response = api_session.get(url, headers={'Authorization': auth.token}, timeout=30)
                    response.raise_for_status()
                    return response.json()
                except Exception as retry_err:
                    logger.error(f"Retry failed after JWT refresh: {retry_err}")
        if raise_errors:
            if status_code == 403:
                logger.error(f"PERMISSION ERROR: Access forbidden (403). Check if Dongle ID {DONGLE_ID} is correct and accessible with your token.")
            elif status_code == 404:
                logger.error(f"NOT FOUND: The requested resource was not found (404). URL: {url}")
            else:
                logger.error(f"HTTP error {status_code} occurred: {e}")
            raise
        return None
    except requests.exceptions.Timeout:
        if raise_errors:
            logger.error(f"TIMEOUT: The request to {url} timed out.")
            raise
        return None
    except requests.exceptions.RequestException as e:
        if raise_errors:
            logger.error(f"NETWORK ERROR: A connection error occurred: {e}")
            raise
        return None

def get_location_cache_file():
    candidates = [
        '/config/last_location.json',
        os.path.join(os.getcwd(), 'config', 'last_location.json'),
        os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'config', 'last_location.json'),
        os.path.join(os.getcwd(), 'last_location.json')
    ]
    for c in candidates:
        d = os.path.dirname(c)
        if os.path.isdir(d) and os.access(d, os.W_OK):
            return c
        if os.path.isfile(c) and os.access(c, os.W_OK):
            return c
    return candidates[0]

def save_location_cache(loc_data):
    if not loc_data or loc_data.get('lat') is None or loc_data.get('lng') is None:
        return
    try:
        cache_file = get_location_cache_file()
        os.makedirs(os.path.dirname(cache_file), exist_ok=True)
        with open(cache_file, 'w') as f:
            json.dump(loc_data, f, indent=2)
        logger.debug(f"Saved location to disk cache: {cache_file}")
    except Exception as e:
        logger.debug(f"Could not save location cache: {e}")

def load_location_cache():
    global _last_known_battery_voltage, _last_known_bearing
    try:
        cache_file = get_location_cache_file()
        if os.path.isfile(cache_file):
            with open(cache_file, 'r') as f:
                data = json.load(f)
                if data and data.get('lat') is not None and data.get('lng') is not None:
                    if data.get('battery_voltage') is not None and _last_known_battery_voltage is None:
                        _last_known_battery_voltage = data.get('battery_voltage')
                    if data.get('bearing') is not None and _last_known_bearing is None:
                        _last_known_bearing = data.get('bearing')
                    return data
    except Exception as e:
        logger.debug(f"Could not load location cache: {e}")
    return None

_last_known_battery_voltage = None
_last_known_bearing = None


def calculate_bearing(lat1, lon1, lat2, lon2):
    """Calculates the compass heading (0-360 deg) between two coordinates."""
    try:
        phi1, lam1, phi2, lam2 = map(math.radians, [float(lat1), float(lon1), float(lat2), float(lon2)])
        dlon = lam2 - lam1
        x = math.sin(dlon) * math.cos(phi2)
        y = math.cos(phi1) * math.sin(phi2) - (math.sin(phi1) * math.cos(phi2) * math.cos(dlon))
        compass_bearing = (math.degrees(math.atan2(x, y)) + 360) % 360
        return round(compass_bearing, 1)
    except Exception:
        return 0


def get_device_location(dongle_id=None):
    """
    Fetches location, vehicle ignition, battery voltage, and device operational status.
    Prioritizes Comma Connect cloud endpoints to minimize and optimize direct connections to the Comma device:
    1. Comma Connect Cloud /v1.1/devices/{dongle_id}/ checks last_athena_ping.
       - If ping_age > 180s, device is powered off: zero calls to Athena. Uses cloud routes / cache.
       - If ping_age <= 180s, device is online: queries Athena deviceState and pandaStates.
    2. If vehicle is confirmed driving (started=True or ignition=True):
       - If Prime active: uses cloud /location.
       - Otherwise: queries Athena gpsLocation for real-time live GPS fix (speed, bearing, coordinates).
    3. If standby (ignition=False) or powered off:
       - Uses Comma Connect cloud /routes endpoint for parked position (no direct device GPS query).
    """
    global _last_known_battery_voltage, _last_known_bearing
    dev_id = dongle_id or DONGLE_ID
    if not dev_id or dev_id == 'your_dongle_id_here':
        logger.error("COMMA_DONGLE_ID not set.")
        return None

    # Step 1: Cloud API (preferred cloud check, zero load on physical device)
    device_info = make_api_request(f"{API_BASE_URL}/v1.1/devices/{dev_id}/", raise_errors=False)

    last_ping = device_info.get('last_athena_ping') if device_info else None
    now = time.time()
    ping_age = (now - last_ping) if last_ping else 9999

    device_power = False
    device_state = 'powered_off'
    ignition = False
    battery_voltage = _last_known_battery_voltage

    # Only communicate with the physical device if the cloud API reports it has pinged recently (<= 180s)
    if ping_age <= 180:
        device_power = True
        athena_url = f"{ATHENA_BASE_URL}/{dev_id}"
        try:
            # Query Athena deviceState for the master openpilot onroad/driving status
            resp = api_session.post(
                athena_url,
                headers={'Authorization': auth.token, 'Content-Type': 'application/json'},
                json={'method': 'getMessage', 'params': {'service': 'deviceState', 'timeout': 1500}, 'jsonrpc': '2.0', 'id': 0},
                timeout=4
            )
            if resp.status_code == 200:
                res = resp.json().get('result', {})
                ds = res.get('deviceState', res) if isinstance(res, dict) else {}
                started = ds.get('started', False)
                ignition = bool(started)
                device_state = 'driving' if started else 'standby'
            else:
                device_power = False
                device_state = 'powered_off'
        except Exception as e:
            logger.debug(f"Athena deviceState attempt failed: {e}")
            device_power = False
            device_state = 'powered_off'

        # Fetch 12V car battery voltage from pandaStates if device is awake
        if device_power:
            try:
                p_resp = api_session.post(
                    athena_url,
                    headers={'Authorization': auth.token, 'Content-Type': 'application/json'},
                    json={'method': 'getMessage', 'params': {'service': 'pandaStates', 'timeout': 1500}, 'jsonrpc': '2.0', 'id': 0},
                    timeout=4
                )
                if p_resp.status_code == 200:
                    res = p_resp.json().get('result', {})
                    ps = res.get('pandaStates', res) if isinstance(res, dict) else (res if isinstance(res, list) else [])
                    if ps and isinstance(ps, list) and len(ps) > 0:
                        raw_v = ps[0].get('voltage')
                        if raw_v is not None and raw_v > 0:
                            battery_voltage = round(raw_v / 1000.0, 2)
                            _last_known_battery_voltage = battery_voltage
                        if ps[0].get('ignitionLine') or ps[0].get('ignitionCan'):
                            ignition = True
                            device_state = 'driving'
            except Exception as e:
                logger.debug(f"Athena pandaStates attempt failed: {e}")

    # If vehicle is confirmed driving and Comma Prime is active on official Comma Connect, use cloud /location.
    # On Konik, /v1/devices/{id}/location returns last route DB coordinates rather than live GPS, so prefer Athena below.
    if (
        device_state == 'driving'
        and is_official_comma_api(API_BASE_URL)
        and device_info
        and device_info.get('prime') is True
    ):
        loc = make_api_request(f"{API_BASE_URL}/v1/devices/{dev_id}/location", raise_errors=False)
        if loc and loc.get('lat') is not None and loc.get('lng') is not None:
            loc['source'] = 'prime_location'
            loc['device_power'] = device_power
            loc['device_state'] = device_state
            loc['ignition'] = ignition
            loc['battery_voltage'] = battery_voltage
            save_location_cache(loc)
            return loc

    # If vehicle is confirmed driving, query live GPS from Athena (prefer internal gpsLocation)
    if device_state == 'driving':
        try:
            athena_url = f"{ATHENA_BASE_URL}/{dev_id}"
            gps = None
            for svc in ('gpsLocation', 'gpsLocationExternal'):
                try:
                    resp = api_session.post(
                        athena_url,
                        headers={'Authorization': auth.token, 'Content-Type': 'application/json'},
                        json={'method': 'getMessage', 'params': {'service': svc, 'timeout': 2000}, 'jsonrpc': '2.0', 'id': 0},
                        timeout=5
                    )
                    if resp.status_code == 200:
                        res_json = resp.json()
                        res = res_json.get('result')
                        if isinstance(res, dict):
                            g = res.get(svc, res)
                            if g and g.get('latitude') is not None and g.get('longitude') is not None:
                                gps = g
                                break
                except Exception as svc_err:
                    logger.debug(f"Athena {svc} attempt failed: {svc_err}")

            if gps:
                lat = gps.get('latitude')
                lng = gps.get('longitude')
                if lat is not None and lng is not None and (lat != 0 or lng != 0):
                    logger.debug(f"Retrieved live GPS via Athena RPC: {lat}, {lng}")
                    b_deg = gps.get('bearingDeg')
                    if b_deg is not None and float(b_deg) > 0:
                        _last_known_bearing = round(float(b_deg), 1)

                    raw_speed = gps.get('speed')
                    live_speed = round(float(raw_speed), 2) if raw_speed is not None and raw_speed >= 0 else 0

                    loc_res = {
                        'lat': float(lat),
                        'lng': float(lng),
                        'speed': live_speed,
                        'bearing': _last_known_bearing if _last_known_bearing is not None else 0,
                        'altitude': gps.get('altitude', 0),
                        'accuracy': gps.get('horizontalAccuracy', 15),
                        'time': gps.get('unixTimestampMillis', int(time.time() * 1000)),
                        'source': 'athena_live',
                        'device_power': device_power,
                        'device_state': device_state,
                        'ignition': ignition,
                        'battery_voltage': battery_voltage
                    }
                    save_location_cache(loc_res)
                    return loc_res
        except Exception as e:
            logger.debug(f"Athena GPS attempt failed: {e}")

    # For Standby (shutdown timer) or Powered Off states (or if Athena GPS fails while driving),
    # prefer Cloud API routes for latest known position without touching device.
    try:
        routes_url = f"{API_BASE_URL}/v1/devices/{dev_id}/routes"
        routes = make_api_request(routes_url, raise_errors=False)
        if routes and isinstance(routes, list) and len(routes) > 0:
            for route in routes[:10]:
                lat = route.get('end_lat')
                lng = route.get('end_lng')
                if lat is None or lng is None or (lat == 0 and lng == 0):
                    lat = route.get('start_lat')
                    lng = route.get('start_lng')
                if lat is not None and lng is not None and (lat != 0 or lng != 0):
                    end_time_str = route.get('end_time') or route.get('start_time')
                    t_ms = route.get('end_time_utc_millis') or route.get('start_time_utc_millis') or int(time.time() * 1000)
                    if end_time_str:
                        try:
                            clean_time = end_time_str
                            if clean_time.endswith('Z'):
                                clean_time = clean_time[:-1]
                            dt = datetime.fromisoformat(clean_time)
                            if dt.tzinfo is None:
                                dt = dt.replace(tzinfo=timezone.utc)
                            t_ms = int(dt.timestamp() * 1000)
                        except Exception:
                            pass
                    logger.debug(f"Retrieved GPS from route '{route.get('fullname', 'unknown')}' (parked): {lat}, {lng}")

                    parked_bearing = _last_known_bearing
                    s_lat = route.get('start_lat')
                    s_lng = route.get('start_lng')
                    if parked_bearing is None and s_lat and s_lng and (s_lat != lat or s_lng != lng):
                        parked_bearing = calculate_bearing(s_lat, s_lng, lat, lng)
                        _last_known_bearing = parked_bearing

                    loc_res = {
                        'lat': float(lat),
                        'lng': float(lng),
                        'speed': 0,
                        'bearing': parked_bearing if parked_bearing is not None else 0,
                        'altitude': 0,
                        'accuracy': 15,
                        'time': t_ms,
                        'source': 'last_route_parked',
                        'device_power': device_power,
                        'device_state': device_state,
                        'ignition': ignition,
                        'battery_voltage': battery_voltage
                    }
                    save_location_cache(loc_res)
                    return loc_res
    except Exception as e:
        logger.error(f"Error fetching route fallback from Comma API: {e}")

    # Fallback to cloud /v1/devices/{id}/location if driving and Athena failed on non-Comma backends
    if device_state == 'driving' and not is_official_comma_api(API_BASE_URL):
        loc = make_api_request(f"{API_BASE_URL}/v1/devices/{dev_id}/location", raise_errors=False)
        if loc and loc.get('lat') is not None and loc.get('lng') is not None and (loc.get('lat') != 0 or loc.get('lng') != 0):
            loc['source'] = 'cloud_location'
            loc['device_power'] = device_power
            loc['device_state'] = device_state
            loc['ignition'] = ignition
            loc['battery_voltage'] = battery_voltage
            save_location_cache(loc)
            return loc

    # Fallback to metadata last_gps in device_info from Cloud API
    if device_info:
        lat = device_info.get('last_gps_lat')
        lng = device_info.get('last_gps_lng')
        if lat is not None and lng is not None and (lat != 0 or lng != 0):
            logger.debug(f"Retrieved GPS from device metadata: {lat}, {lng}")
            loc_res = {
                'lat': float(lat),
                'lng': float(lng),
                'speed': device_info.get('last_gps_speed', 0),
                'bearing': device_info.get('last_gps_bearing', 0),
                'accuracy': device_info.get('last_gps_accuracy', device_info.get('last_gps_accur', 0)),
                'altitude': 0,
                'time': device_info.get('last_gps_time', int(time.time() * 1000)),
                'source': 'device_cached',
                'device_power': device_power,
                'device_state': device_state,
                'ignition': ignition,
                'battery_voltage': battery_voltage
            }
            save_location_cache(loc_res)
            return loc_res

    # Persistent disk cache fallback
    cached = load_location_cache()
    if cached:
        logger.debug(f"Retrieved GPS from persistent disk cache: {cached.get('lat')}, {cached.get('lng')}")
        cached_res = dict(cached)
        cached_res['source'] = cached.get('source', 'cached_disk')
        cached_res['device_power'] = device_power
        cached_res['device_state'] = device_state
        cached_res['ignition'] = ignition
        if battery_voltage is not None:
            cached_res['battery_voltage'] = battery_voltage
        if _last_known_bearing is not None:
            cached_res['bearing'] = _last_known_bearing
        return cached_res

    logger.debug("No location data could be retrieved from any source.")
    return None
