import random
import time
import requests
from datetime import datetime
from models.prop import Prop

RATE_LIMIT_RETRIES = 6

def retry_after_seconds(response):
    raw = (response.headers.get('Retry-After') or '').strip()
    if not raw:
        return None
    try:
        return max(0.0, float(raw))
    except ValueError:
        return None

def _backoff_seconds(attempt, response=None):
    delay = None
    if response is not None:
        delay = retry_after_seconds(response)
    if delay is None:
        delay = min(60, 8 * (2 ** (attempt - 1)))
    return delay + random.uniform(0.5, 1.5)

def _wait(url, attempt, delay):
    print(
        f"Rate limited for {url} "
        f"(attempt {attempt}/{RATE_LIMIT_RETRIES}), "
        f"waiting {delay:.1f}s"
    )
    time.sleep(delay)

def fetch(url):
    rate_limit_attempt = 0
    while True:
        response = requests.get(url, allow_redirects=False, timeout=15)
        if response.status_code != 429:
            return response

        rate_limit_attempt += 1
        if rate_limit_attempt > RATE_LIMIT_RETRIES:
            return response

        _wait(url, rate_limit_attempt, _backoff_seconds(rate_limit_attempt, response))

def navigation_status(driver):
    try:
        status = driver.execute_script(
            "const nav = performance.getEntriesByType('navigation')[0];"
            "return nav ? nav.responseStatus : 0;"
        )
        return int(status or 0)
    except Exception:
        return 0

def is_rate_limited(driver):
    if navigation_status(driver) == 429:
        return True
    title = (driver.title or '').lower()
    return 'too many requests' in title

def load_page(driver, url):
    rate_limit_attempt = 0
    while True:
        driver.get(url)
        time.sleep(1)
        if not is_rate_limited(driver):
            return

        rate_limit_attempt += 1
        if rate_limit_attempt > RATE_LIMIT_RETRIES:
            return

        _wait(url, rate_limit_attempt, _backoff_seconds(rate_limit_attempt))

def skip_rate_limited(db, prop):
    Prop(db, prop).update({ 'reviewed_at': datetime.now().timestamp() })
    print(f"Skipped place {prop['source_id']} due to rate limit.")
