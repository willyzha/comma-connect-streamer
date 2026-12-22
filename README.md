<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/icon-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/icon.png">
    <img alt="Comma Connect Streamer" src="assets/icon.png" width="120" height="120">
  </picture>
  <h1>Comma Connect Streamer</h1>
  <p>Download driving clips and track vehicle location from Comma.ai / openpilot devices, streaming video via RTSP (MediaMTX) and publishing live GPS tracking directly to Home Assistant via MQTT.</p>
</div>

## Features

- **RTSP Video Stream**: Continuously streams recent dashcam clips via MediaMTX and Linux FIFOs with seamless fallback to "Offline" and "Loading" screens.
- **HUD Overlays & Upscaling**: Burn-in timestamps and route metadata onto the video stream, with optional single-pass 2x Lanczos upscaling (`1052x660`), deblocking, and Contrast Adaptive Sharpening (`CAS`).
- **Home Assistant MQTT Device Tracker**: Native GPS tracker with auto-discovery, interactive map positioning, zone tracking (`home` / `not_home`), live speed, bearing, and location source diagnostics.
- **Multi-Tiered GPS Fallback**: Seamlessly resolves location using live Athena RPC, cached device GPS, or parked coordinates from the latest drive.
- **Dockerized**: Easy single-container deployment with pre-built multi-service supervisor.


## Quick Start

### 1. Configure Settings
Copy the example configuration file:
```bash
cp config.conf.example config.conf
```
Edit `config.conf` (or `config/config.conf`) and set your device details:
* `COMMA_DONGLE_ID`: Your Dongle ID (found in [Konik](https://stable.konik.ai) or Comma Connect).
* `COMMA_JWT_KEY`: Your JWT token (from [Konik](https://stable.konik.ai) or [jwt.comma.ai](https://jwt.comma.ai)).
* `COMMA_API_URL`: Defaults to Konik (`https://api.konik.ai`). Set to `https://api.commadotai.com` to use official Comma Connect instead.

When connected to Konik, the streamer automatically rolls your 90-day JWT forward via `/v2/user/token` whenever fewer than `JWT_REFRESH_THRESHOLD_DAYS` (default: `30`) days remain, persisting the refreshed token to `JWT_CACHE_PATH` (default: `/config/jwt.cache`).

*(Note: When mounting `./config:/config` in Docker, the container will automatically initialize `./config/config.conf` on first boot if it does not already exist).*

### 2. Launch with Docker Compose
```bash
docker compose up --build -d
```

### 3. Access Video Stream
Open VLC, ffplay, or any RTSP client and connect to:
- **RTSP**: `rtsp://<server-ip>:8554/comma_dashcam`
* **HLS**: `http://<server-ip>:8888/comma_dashcam`
* **WebRTC**: `http://<server-ip>:8889/comma_dashcam`

### 4. Web Configuration UI (Optional)
Open `http://<server-ip>:8080` in your browser to manage settings without SSH or editing files manually:
- **Zero-polling low-power design**: Loads once on open and updates only on click, generating zero idle CPU or network wakeups.
- **Konik / Comma Setup**: 1-click **Sign in with Konik (GitHub)** OAuth flow (exchanges code directly for a 90-day JWT without headless browser overhead), **Fetch Paired Devices** picker, preset switcher, live Athena URL preview, and one-click connection test.
- **JWT Health & Refresh**: Shows expiration timestamp, days remaining, and a manual **Refresh JWT Now** action for Konik's `/v2/user/token`.
- **Live Worker Reload**: Applies changes cleanly to the downloader and MQTT bridge without interrupting MediaMTX.

## Home Assistant MQTT Integration

The streamer directly publishes to Home Assistant using **MQTT Auto-Discovery**. Home Assistant will automatically create a device card under **Settings > Devices & Services > MQTT** containing:
* **Device Tracker** (`device_tracker.comma_<dongle_id>`): Displays live vehicle position on the Home Assistant map and automatically calculates zone entry/exit (`home`, `work`, `not_home`).
* **Address Sensor** (`sensor.comma_<dongle_id>_address`): Automatic reverse-geocoded human-readable street address via OpenStreetMap.
* **Vehicle Speed Sensor** (`sensor.comma_<dongle_id>_speed`): Real-time speed with configurable units (`km/h`, `mph`, `m/s`).
* **Location Source Sensor** (`sensor.comma_<dongle_id>_source`): Diagnostic sensor showing GPS source (`athena_live`, `device_cached`, or `last_route_parked`).
* **Bearing Sensor** (`sensor.comma_<dongle_id>_bearing`): Compass heading in degrees.
* **Availability Tracking**: Uses MQTT Last Will and Testament (LWT) to mark entities as online/offline automatically.

### Enabling MQTT in `config.conf`:
```ini
ENABLE_MQTT=True
MQTT_HOST=192.168.1.100
MQTT_PORT=1883
MQTT_USER=homeassistant
MQTT_PASSWORD=your_mqtt_password
MQTT_DEVICE_NAME=Toyota Corolla
MQTT_SPEED_UNIT=km/h
LOCATION_POLL_INTERVAL=60
ENABLE_REVERSE_GEOCODE=True
```

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `COMMA_DONGLE_ID` | Required | 16-character Comma / Konik Dongle ID |
| `COMMA_JWT_KEY` | Required | Konik or Comma JWT token |
| `COMMA_API_URL` | `https://api.konik.ai` | Cloud API base URL (`https://api.commadotai.com` for Comma Connect) |
| `COMMA_ATHENA_URL` | Auto-derived | Athena RPC base URL (`https://api.konik.ai/ws` for Konik, `https://athena.comma.ai` for Comma) |
| `JWT_CACHE_PATH` | `/config/jwt.cache` | Persistent cache file for automatically refreshed JWTs |
| `JWT_AUTO_REFRESH` | `True` (Konik) / `False` (Comma) | Enable rolling JWT refresh via `/v2/user/token` |
| `JWT_REFRESH_THRESHOLD_DAYS` | `30` | Days before expiry to proactively refresh JWT |
| `WRITE_TIMESTAMPS` | `True` | Burn-in timestamps and route info on stream |
| `UPSCALE_VIDEO` | `True` | Dynamically detect input resolution, normalize to `1052x660` (skip redundant scaling on native `1052x660`), and apply CAS sharpening |
| `VIDEO_DENOISE_MODE` | `auto` | Control `deblock` + `hqdn3d` temporal denoise: `auto` (only on clips smaller than `1052x660`), `off`, or `on` |
| `UPSCALE_SHARPEN_STRENGTH` | `0.5` | Contrast Adaptive Sharpening strength (`0.0`, `0.3`, `0.5`, `0.7`, `0.9`) |
| `DEWARP_FISHEYE` | `False` | Rectify Comma 3/3X wide-angle fisheye clips into a flat rectangle (`v360`) |
| `DEWARP_FOV` | `100` | Rectilinear horizontal FOV in degrees (`90`, `100`, `105`, `110`) |
| `IDLE_STREAM_MODE` | `always_on` | Idle behavior when parked: `frigate_auto_disable`, `frigate_record_pause`, or `always_on` |
| `DYNAMIC_OFFLINE_CARD` | `True` | Render a compact 2s parked status card (battery, state, location) instead of static offline clip |
| `FRIGATE_MQTT_PREFIX` | `frigate` | MQTT topic prefix configured in Frigate |
| `FRIGATE_CAMERA_NAME` | `comma_dashcam` | Camera name in Frigate to control via MQTT |
| `FRIGATE_PREROLL_SECONDS` | `6` | Seconds of pre-roll streamed while Frigate connects before Frame 0 of a real clip |
| `FRIGATE_TAIL_SECONDS` | `15` | Seconds of tail frames streamed after the last clip before disabling/pausing Frigate |
| `DISABLE_COMMA` | `False` | Disable driving clip downloader |
| `TIME_RANGE_DAYS` | `3` | How many days back to search for driving clips |
| `ENABLE_MQTT` | `False` | Enable Home Assistant MQTT device tracker & sensors |
| `MQTT_HOST` | `localhost` | MQTT broker hostname / IP |
| `MQTT_PORT` | `1883` | MQTT broker port |
| `MQTT_USER` | None | MQTT broker username (optional) |
| `MQTT_PASSWORD` | None | MQTT broker password (optional) |
| `MQTT_DEVICE_NAME` | `Comma <dongle_id>` | Custom friendly device name in Home Assistant |
| `ENABLE_REVERSE_GEOCODE` | `True` | Automatically reverse-geocode GPS into street address |
| `MQTT_SPEED_UNIT` | `km/h` | Speed sensor unit (`km/h`, `mph`, `m/s`) |
| `LOCATION_POLL_INTERVAL` | `60` | Location polling interval in seconds |
| `LOADING_PATH` | `/app/assets/loading.ts` | Path to loading video screen |
| `OFFLINE_PATH` | `/app/assets/offline.ts` | Path to offline video screen |
| `ENABLE_WEB_UI` | `True` | Enable lightweight HTTP configuration Web UI |
| `WEB_UI_PORT` | `8080` | TCP port for the Web Configuration UI |
| `WEB_UI_HOST` | `0.0.0.0` | Bind address for the Web Configuration UI |
| `WEB_UI_USER` | `admin` | HTTP Basic Auth username when `WEB_UI_PASSWORD` is set |
| `WEB_UI_PASSWORD` | Empty | Optional Basic Auth password for Web UI access |
