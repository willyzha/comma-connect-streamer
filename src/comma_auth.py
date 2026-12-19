import base64
from datetime import datetime, timezone
import json
import logging
import os
import threading
import time
from urllib.parse import urlparse

import requests

try:
    from automate_login import get_jwt_via_playwright
except ImportError:
    get_jwt_via_playwright = None

logger = logging.getLogger('comma_auth')

DEFAULT_API_URL = 'https://api.konik.ai'


def is_official_comma_api(api_url: str) -> bool:
    """Returns True when api_url points to official Comma.ai hosts."""
    if not api_url:
        return False
    parsed = urlparse(api_url if '://' in api_url else f'https://{api_url}')
    host = (parsed.hostname or '').lower()
    return (
        host == 'commadotai.com'
        or host.endswith('.commadotai.com')
        or host == 'comma.ai'
        or host.endswith('.comma.ai')
    )


def _format_expiry_utc(exp: float | None) -> str:
    if exp is None:
        return 'unknown'
    return datetime.fromtimestamp(exp, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')


class CommaAuth:
    """
    Manages JWT authentication with persistent caching, Konik rolling refresh,
    and multi-process cache synchronization.
    """

    def __init__(
        self,
        jwt_key=None,
        github_user=None,
        github_pass=None,
        cache_path='/config/jwt.cache',
        api_url=DEFAULT_API_URL,
        auto_refresh=None,
        refresh_threshold_days=30,
        refresh_cooldown_seconds=3600,
    ):
        self.github_user = github_user
        self.github_pass = github_pass
        self.cache_path = cache_path
        self.api_url = (api_url or DEFAULT_API_URL).strip().rstrip('/')
        self.auto_refresh = (
            (not is_official_comma_api(self.api_url))
            if auto_refresh is None
            else bool(auto_refresh)
        )
        self.refresh_buffer_seconds = max(0, int(refresh_threshold_days)) * 86400
        self._refresh_cooldown_seconds = max(0, int(refresh_cooldown_seconds))
        self._last_refresh_attempt = 0.0
        self._lock = threading.RLock()

        env_token = self._format_token(jwt_key)
        cached_token = self._load_cache()
        self._jwt_key, source = self._select_best_token(env_token, cached_token)

        if self._jwt_key:
            exp = self.get_token_expiry(self._jwt_key)
            logger.info(
                "Using JWT token from %s (API: %s, expires: %s).",
                source,
                self.api_url,
                _format_expiry_utc(exp),
            )
        else:
            logger.warning("No valid JWT token configured for %s.", self.api_url)

    def _format_token(self, token):
        if not token:
            return None
        token = str(token).strip()
        if token in ('your_jwt_key_here', 'JWT your_jwt_key_here', ''):
            return None
        if not token.startswith('JWT '):
            return f"JWT {token}"
        return token

    def _strip_prefix(self, token):
        formatted = self._format_token(token)
        if not formatted:
            return None
        return formatted.split(' ', 1)[1].strip()

    def _decode_payload(self, token: str) -> dict | None:
        raw = self._strip_prefix(token)
        if not raw:
            return None
        parts = raw.split('.')
        if len(parts) != 3:
            return None
        try:
            payload_b64 = parts[1]
            missing_padding = len(payload_b64) % 4
            if missing_padding:
                payload_b64 += '=' * (4 - missing_padding)
            decoded = base64.urlsafe_b64decode(payload_b64.encode('ascii')).decode('utf-8')
            payload = json.loads(decoded)
            return payload if isinstance(payload, dict) else None
        except Exception as e:
            logger.debug(f"Error decoding JWT payload: {e}")
            return None

    def get_token_expiry(self, token: str) -> float | None:
        payload = self._decode_payload(token)
        if not payload:
            return None
        exp = payload.get('exp')
        if isinstance(exp, bool) or not isinstance(exp, (int, float)):
            return None
        return float(exp)

    def get_token_identity(self, token: str) -> str | None:
        payload = self._decode_payload(token)
        if not payload:
            return None
        ident = payload.get('identity')
        if ident is None:
            ident = payload.get('sub')
        if ident is None:
            return None
        ident_str = str(ident).strip()
        return ident_str or None

    def is_token_expired(self, token, buffer_seconds=300):
        """Checks if a JWT is missing, invalid, or within buffer_seconds of expiry."""
        exp = self.get_token_expiry(token)
        if exp is None:
            return True
        return time.time() > (exp - buffer_seconds)

    def _select_best_token(self, env_token, cached_token):
        if env_token and not cached_token:
            return env_token, 'environment'
        if cached_token and not env_token:
            return cached_token, 'cache'
        if not env_token and not cached_token:
            return None, 'none'

        env_id = self.get_token_identity(env_token)
        cache_id = self.get_token_identity(cached_token)
        if env_id is not None and cache_id is not None and env_id != cache_id:
            return env_token, 'environment'

        env_exp = self.get_token_expiry(env_token)
        cache_exp = self.get_token_expiry(cached_token)
        if cache_exp is not None and (env_exp is None or cache_exp > env_exp):
            return cached_token, 'cache'
        return env_token, 'environment'

    def _load_cache(self):
        """Loads the token from cache JSON (or legacy plain-text cache file)."""
        if not self.cache_path or not os.path.exists(self.cache_path):
            return None
        try:
            with open(self.cache_path, 'r', encoding='utf-8') as f:
                raw = f.read().strip()
            if not raw:
                return None
            try:
                data = json.loads(raw)
                if isinstance(data, dict):
                    cached_api = str(data.get('api_url', '')).strip().rstrip('/')
                    if cached_api and cached_api != self.api_url:
                        logger.info(
                            "Ignoring cached JWT for %s (current API is %s).",
                            cached_api,
                            self.api_url,
                        )
                        return None
                    return self._format_token(data.get('token'))
            except json.JSONDecodeError:
                # Backward compatibility with legacy plain-text jwt.cache files
                return self._format_token(raw)
        except Exception as e:
            logger.error(f"Failed to load token cache: {e}")
        return None

    def _save_cache(self, token):
        """Atomically writes the token and API metadata to the cache file with 0600 permissions."""
        if not self.cache_path or not token:
            return
        tmp_path = f"{self.cache_path}.{os.getpid()}.tmp"
        try:
            cache_dir = os.path.dirname(os.path.abspath(self.cache_path))
            os.makedirs(cache_dir, exist_ok=True)
            payload = {
                'api_url': self.api_url,
                'token': token,
                'updated_at': int(time.time()),
            }
            with open(tmp_path, 'w', encoding='utf-8') as f:
                json.dump(payload, f)
            os.chmod(tmp_path, 0o600)
            os.replace(tmp_path, self.cache_path)
            logger.info(f"JWT token cached to {self.cache_path}")
        except Exception as e:
            logger.error(f"Failed to save token cache: {e}")
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except OSError:
                pass

    def _reload_fresher_from_cache(self) -> bool:
        """Adopts a newer valid token written to cache by another process."""
        cached_token = self._load_cache()
        if not cached_token or self.is_token_expired(cached_token, buffer_seconds=0):
            return False

        cur_id = self.get_token_identity(self._jwt_key)
        cache_id = self.get_token_identity(cached_token)
        if cur_id is not None and cache_id is not None and cur_id != cache_id:
            return False

        cur_exp = self.get_token_expiry(self._jwt_key)
        cache_exp = self.get_token_expiry(cached_token)
        if (
            self._jwt_key is None
            or self.is_token_expired(self._jwt_key, buffer_seconds=0)
            or (cache_exp is not None and (cur_exp is None or cache_exp > cur_exp))
        ):
            self._jwt_key = cached_token
            logger.info(
                "Adopted fresher JWT token from cache (expires: %s).",
                _format_expiry_utc(cache_exp),
            )
            return True
        return False

    def refresh_via_api(self) -> bool:
        """Refreshes the Konik JWT via GET {api_url}/v2/user/token."""
        if not self.auto_refresh:
            return False
        if not self._jwt_key or self.is_token_expired(self._jwt_key, buffer_seconds=0):
            logger.warning("Cannot refresh via API without an unexpired JWT token.")
            return False

        url = f"{self.api_url}/v2/user/token"
        try:
            resp = requests.get(
                url,
                headers={'Authorization': self._jwt_key},
                timeout=15,
            )
            if resp.status_code != 200:
                logger.warning(f"JWT refresh via {url} returned HTTP {resp.status_code}.")
                return False

            data = resp.json()
            raw_new = data.get('access_token') if isinstance(data, dict) else None
            formatted = self._format_token(raw_new)
            if not formatted:
                logger.warning("JWT refresh response missing access_token.")
                return False

            raw_stripped = self._strip_prefix(formatted)
            if not raw_stripped or len(raw_stripped.split('.')) != 3:
                logger.warning("JWT refresh returned malformed access_token.")
                return False

            if self.is_token_expired(formatted, buffer_seconds=60):
                logger.warning("JWT refresh returned an already-expired or short-lived token.")
                return False

            self._jwt_key = formatted
            self._save_cache(self._jwt_key)
            masked = f"{raw_stripped[:10]}...{raw_stripped[-10:]}"
            exp = self.get_token_expiry(self._jwt_key)
            logger.info(
                "Refreshed JWT via API (%s, expires: %s).",
                masked,
                _format_expiry_utc(exp),
            )
            return True
        except Exception as e:
            logger.warning(f"JWT refresh via {url} failed: {e}")
            return False

    def refresh(self, force=False):
        """Refreshes the JWT token via cache sync, Konik API, or Playwright (Comma only)."""
        with self._lock:
            if self._reload_fresher_from_cache():
                if force or not self.is_token_expired(
                    self._jwt_key, buffer_seconds=self.refresh_buffer_seconds
                ):
                    return True

            now = time.time()
            if not force and (now - self._last_refresh_attempt) < self._refresh_cooldown_seconds:
                return False
            self._last_refresh_attempt = now

            if (
                self.auto_refresh
                and self._jwt_key
                and not self.is_token_expired(self._jwt_key, buffer_seconds=0)
            ):
                if self.refresh_via_api():
                    return True

            if self.github_user and self.github_pass and is_official_comma_api(self.api_url):
                if not get_jwt_via_playwright:
                    logger.warning("Playwright is not installed. Automated login unavailable.")
                    return False
                logger.info("Refreshing JWT token via Playwright automation...")
                start_time = time.time()
                new_jwt = get_jwt_via_playwright(self.github_user, self.github_pass)
                duration = time.time() - start_time

                if new_jwt:
                    self._jwt_key = self._format_token(new_jwt)
                    self._save_cache(self._jwt_key)
                    masked_token = f"{new_jwt[:10]}...{new_jwt[-10:]}"
                    logger.info(
                        f"Successfully refreshed and cached JWT token in {duration:.2f}s. "
                        f"Token: {masked_token}"
                    )
                    return True
                logger.error(f"Playwright automation failed to retrieve JWT after {duration:.2f}s.")

            return False

    @property
    def token(self):
        """Returns the current JWT token, refreshing proactively when near expiry."""
        with self._lock:
            if (
                self.auto_refresh
                and self._jwt_key
                and not self.is_token_expired(self._jwt_key, buffer_seconds=0)
                and self.is_token_expired(self._jwt_key, buffer_seconds=self.refresh_buffer_seconds)
            ):
                logger.info("JWT token is within refresh threshold. Refreshing via API...")
                self.refresh(force=False)
            elif is_official_comma_api(self.api_url) and self.github_user and self.github_pass:
                if self.is_token_expired(self._jwt_key, buffer_seconds=604800):
                    logger.info("JWT token has less than 1 week remaining. Refreshing...")
                    self.refresh(force=False)
            return self._jwt_key

    def handle_401(self):
        """Attempts cache sync or Comma Playwright recovery on 401 Unauthorized."""
        with self._lock:
            prev_token = self._jwt_key
            if self._reload_fresher_from_cache() and self._jwt_key != prev_token:
                return True
            if is_official_comma_api(self.api_url) and self.github_user and self.github_pass:
                logger.info("401 Unauthorized received. Triggering immediate JWT refresh...")
                return self.refresh(force=True)
            logger.error(
                "401 Unauthorized from %s: JWT is invalid or expired. "
                "Update COMMA_JWT_KEY with a fresh token from https://stable.konik.ai.",
                self.api_url,
            )
            return False
