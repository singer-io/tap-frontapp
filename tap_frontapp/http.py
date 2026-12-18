import json
import math
import time

import requests
import backoff
import singer
from singer import metrics

RETRY_RATE_LIMIT = 60

LOGGER = singer.get_logger()


class RateLimitException(Exception):
    pass


class RetryAfterTooLong(RateLimitException):
    """Raised when the requested retry delay exceeds the caller's limit."""


class MetricsRateLimitException(Exception):
    pass


class FrontappForbiddenError(Exception):
    """Raised when the API returns HTTP 403 Forbidden."""
    pass


class Client(object):
    BASE_URL = 'https://api2.frontapp.com'

    def __init__(self, config):
        self.token = 'Bearer ' + config.get('token')
        self.session = requests.Session()

        self.calls_remaining = None
        self.limit_reset = None
        self._retry_after = RETRY_RATE_LIMIT

    def url(self, path):
        return self.BASE_URL + path

    def _rate_limit_backoff(self):
        """
        Bound wait‐generator: on each retry backoff will call next()
        and sleep for self._retry_after seconds.
        """
        while True:
            yield self._retry_after

    def request(self, method, url, max_retry_after=None, **kwargs):
        @backoff.on_exception(
            self._rate_limit_backoff,
            RateLimitException,
            max_tries=2,
            jitter=None,
            giveup=lambda error: isinstance(error, RetryAfterTooLong),
        )
        def _call():
            if self.calls_remaining is not None and self.calls_remaining == 0:
                wait = math.ceil(self.limit_reset - time.time())
                if max_retry_after is not None and wait > max_retry_after:
                    raise RetryAfterTooLong(
                        f"Rate limit reset in {wait} seconds exceeds the "
                        f"{max_retry_after}-second limit"
                    )
                if 0 < wait <= 300:
                    time.sleep(wait)

            if 'headers' not in kwargs:
                kwargs['headers'] = {}
            if self.token:
                kwargs['headers']['Authorization'] = self.token

            kwargs['headers']['Content-Type'] = 'application/json'

            if 'endpoint' in kwargs:
                endpoint = kwargs['endpoint']
                del kwargs['endpoint']
                with metrics.http_request_timer(endpoint) as timer:
                    response = requests.request(method, url, **kwargs)
                    timer.tags[metrics.Tag.http_status_code] = response.status_code
            else:
                response = requests.request(method, url, **kwargs)

            self.calls_remaining = int(response.headers['X-Ratelimit-Remaining'])
            self.limit_reset = float(response.headers['X-Ratelimit-Reset'])

            if response.status_code in [429, 503]:
                try:
                    self._retry_after = float(response.headers.get("retry-after", RETRY_RATE_LIMIT))
                    if not math.isfinite(self._retry_after) or self._retry_after < 0:
                        self._retry_after = RETRY_RATE_LIMIT
                except (TypeError, ValueError):
                    self._retry_after = RETRY_RATE_LIMIT

                if max_retry_after is not None and self._retry_after > max_retry_after:
                    raise RetryAfterTooLong(
                        f"Retry-After {self._retry_after} seconds exceeds the "
                        f"{max_retry_after}-second limit: {response.text}"
                    )
                raise RateLimitException(response.text)
            if response.status_code == 423:
                raise MetricsRateLimitException()
            if response.status_code == 403:
                raise FrontappForbiddenError(
                    f"HTTP-error-code: 403, Error: {response.text}"
                )
            try:
                response.raise_for_status()
            except:
                LOGGER.error('{} - {}'.format(response.status_code, response.text))
                raise

            return response

        return _call()

    def get_report_metrics(self, url, **kwargs):
        response = self.request('get', url, **kwargs)
        return response.json().get('metrics', [])

    def create_report(self, path, data, **kwargs):
        url = self.url(path)
        kwargs['data'] = json.dumps(data)
        response = self.request('post', url, **kwargs)
        if response.json().get('_links', {}).get('self'):
            return response.json()['_links']['self']

        return {}

    def list_metrics(self, path, **kwargs):
        url = self.url(path)
        response = self.request('get', url, **kwargs)
        return response.json().get('_results', [])
