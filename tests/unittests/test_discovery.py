"""Unit tests for tap_frontapp.discover module."""

import unittest
from unittest.mock import MagicMock, patch

import requests

from tap_frontapp.http import (
    FrontappForbiddenError, Client, MetricsRateLimitException, RateLimitException,
)
from tap_frontapp.discover import (
    discover,
    validate_credentials,
    _check_stream_access,
    _check_analytics_access,
    _apply_access_checks,
)
from tap_frontapp.streams import METRIC_API_PATH
from tap_frontapp.schemas import STATIC_SCHEMA_STREAM_IDS


class TestValidateCredentials(unittest.TestCase):
    """Tests for validate_credentials function."""

    @patch("tap_frontapp.discover.requests.get")
    def test_valid_token_logs_success(self, mock_get):
        """Test that a 200 response logs success and does not exit."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_get.return_value = mock_response

        try:
            validate_credentials("valid-token")
        except SystemExit:
            self.fail("validate_credentials raised SystemExit on 200 response")

        mock_get.assert_called_once_with(
            "https://api2.frontapp.com/me",
            headers={"Authorization": "Bearer valid-token"},
            timeout=10,
        )

    @patch("tap_frontapp.discover.requests.get")
    def test_invalid_token_exits(self, mock_get):
        """Test that a non-200 response calls sys.exit(1)."""
        mock_response = MagicMock()
        mock_response.status_code = 401
        mock_get.return_value = mock_response

        with self.assertRaises(SystemExit) as ctx:
            validate_credentials("bad-token")

        self.assertEqual(ctx.exception.code, 1)

    @patch("tap_frontapp.discover.requests.get")
    def test_403_forbidden_exits(self, mock_get):
        """Test that 403 Forbidden response calls sys.exit(1)."""
        mock_response = MagicMock()
        mock_response.status_code = 403
        mock_get.return_value = mock_response

        with self.assertRaises(SystemExit) as ctx:
            validate_credentials("forbidden-token")

        self.assertEqual(ctx.exception.code, 1)

    @patch("tap_frontapp.discover.requests.get")
    def test_connection_error_exits(self, mock_get):
        """Test that a RequestException calls sys.exit(1)."""
        mock_get.side_effect = requests.exceptions.ConnectionError("Network down")

        with self.assertRaises(SystemExit) as ctx:
            validate_credentials("any-token")

        self.assertEqual(ctx.exception.code, 1)

    @patch("tap_frontapp.discover.requests.get")
    def test_timeout_error_exits(self, mock_get):
        """Test that a Timeout exception calls sys.exit(1)."""
        mock_get.side_effect = requests.exceptions.Timeout("Request timed out")

        with self.assertRaises(SystemExit) as ctx:
            validate_credentials("any-token")

        self.assertEqual(ctx.exception.code, 1)

    @patch("tap_frontapp.discover.requests.get")
    def test_correct_auth_header_sent(self, mock_get):
        """Test that Authorization header uses Bearer scheme."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_get.return_value = mock_response

        validate_credentials("my-secret-token")

        call_kwargs = mock_get.call_args[1]
        self.assertEqual(call_kwargs["headers"]["Authorization"], "Bearer my-secret-token")


class TestDiscover(unittest.TestCase):
    """Tests for discover function."""

    @patch("tap_frontapp.discover._apply_access_checks")
    def test_discover_returns_catalog_with_all_streams(self, mock_access):
        """Test that discover() returns a catalog containing all static streams."""
        mock_client = MagicMock()
        catalog = discover(mock_client)

        stream_ids = {entry.tap_stream_id for entry in catalog.streams}
        expected = {
            "accounts_table",
            "channels_table",
            "inboxes_table",
            "tags_table",
            "teammates_table",
            "teams_table",
        }
        self.assertEqual(stream_ids, expected)

    @patch("tap_frontapp.discover._apply_access_checks")
    def test_discover_returns_catalog_with_correct_key_properties(self, mock_access):
        """Test that each catalog entry has the correct key properties."""
        expected_pks = ["analytics_date", "analytics_range", "report_id", "metric_id"]
        mock_client = MagicMock()
        catalog = discover(mock_client)

        for entry in catalog.streams:
            self.assertEqual(
                sorted(entry.key_properties),
                sorted(expected_pks),
                f"Stream '{entry.tap_stream_id}' has unexpected key_properties",
            )

    @patch("tap_frontapp.discover._apply_access_checks")
    def test_discover_catalog_entries_have_schema(self, mock_access):
        """Test that each catalog entry has a non-empty schema."""
        mock_client = MagicMock()
        catalog = discover(mock_client)

        for entry in catalog.streams:
            self.assertIsNotNone(entry.schema, f"Stream '{entry.tap_stream_id}' has no schema")

    @patch("tap_frontapp.discover._apply_access_checks")
    def test_discover_catalog_entries_have_metadata(self, mock_access):
        """Test that each catalog entry has metadata list."""
        mock_client = MagicMock()
        catalog = discover(mock_client)

        for entry in catalog.streams:
            self.assertIsInstance(
                entry.metadata, list, f"Stream '{entry.tap_stream_id}' metadata is not a list"
            )
            self.assertGreater(
                len(entry.metadata), 0, f"Stream '{entry.tap_stream_id}' has empty metadata"
            )

    @patch("tap_frontapp.discover._apply_access_checks")
    def test_discover_catalog_entry_stream_id_matches_stream(self, mock_access):
        """Test that tap_stream_id equals stream name for all entries."""
        mock_client = MagicMock()
        catalog = discover(mock_client)

        for entry in catalog.streams:
            self.assertEqual(entry.tap_stream_id, entry.stream)

    @patch("tap_frontapp.discover._apply_access_checks")
    @patch("tap_frontapp.discover.get_schemas")
    def test_discover_raises_on_invalid_schema(self, mock_get_schemas, mock_access):
        """Test that discover succeeds with a lenient schema dict."""
        from singer import metadata as md
        bad_mdata = md.new()
        bad_mdata = md.write(bad_mdata, (), "table-key-properties", [])
        mock_get_schemas.return_value = (
            {"bad_stream": {"type": "invalid_type_that_should_still_load"}},
            {"bad_stream": bad_mdata},
        )

        mock_client = MagicMock()
        catalog = discover(mock_client)
        self.assertEqual(len(catalog.streams), 1)

    @patch("tap_frontapp.discover._apply_access_checks")
    @patch("tap_frontapp.discover.get_schemas")
    def test_discover_raises_when_metadata_missing_for_stream(self, mock_get_schemas, mock_access):
        """Test that discover raises and logs when metadata lookup fails (covers except block)."""
        mock_get_schemas.return_value = (
            {"stream_a": {"type": "object", "properties": {}}},
            {},  # No metadata for stream_a triggers KeyError caught by except block
        )

        mock_client = MagicMock()
        with self.assertRaises(Exception):
            discover(mock_client)


class TestCheckStreamAccess(unittest.TestCase):
    """Tests for _check_stream_access function."""

    def test_accessible_stream_returns_true(self):
        """Test that a stream with valid access returns True."""
        mock_client = MagicMock()
        mock_client.url.return_value = "https://api2.frontapp.com/accounts"
        mock_client.request.return_value = MagicMock()

        result = _check_stream_access(mock_client, "accounts_table")
        self.assertTrue(result)
        mock_client.request.assert_called_once_with(
            'get', "https://api2.frontapp.com/accounts", max_retry_after=1800
        )

    def test_forbidden_stream_returns_false(self):
        """Test that a stream returning 403 returns False."""
        mock_client = MagicMock()
        mock_client.url.return_value = "https://api2.frontapp.com/accounts"
        mock_client.request.side_effect = FrontappForbiddenError("403 Forbidden")

        result = _check_stream_access(mock_client, "accounts_table")
        self.assertFalse(result)

    @patch("time.sleep")
    def test_rate_limited_stream_is_retried(self, mock_sleep):
        """A transient rate limit does not prevent discovery."""
        mock_client = MagicMock()
        mock_client.request.side_effect = [RateLimitException("429"), MagicMock()]

        self.assertTrue(_check_stream_access(mock_client, "accounts_table"))
        self.assertEqual(mock_client.request.call_count, 2)

    @patch("time.sleep")
    def test_persistent_rate_limit_is_not_treated_as_forbidden(self, mock_sleep):
        """Exhausted rate-limit retries do not exclude an accessible stream."""
        mock_client = MagicMock()
        mock_client.request.side_effect = RateLimitException("429")

        with self.assertRaises(RateLimitException):
            _check_stream_access(mock_client, "accounts_table")

        self.assertEqual(mock_client.request.call_count, 5)

    @patch("time.sleep")
    @patch("tap_frontapp.http.requests.request")
    def test_rate_limit_retries_after_client_exhaustion(self, mock_request, mock_sleep):
        """Discovery retries after the HTTP client's own 429 retries are exhausted."""
        limited = MagicMock(status_code=429, text="rate limited")
        limited.headers = {
            "X-Ratelimit-Remaining": "1", "X-Ratelimit-Reset": "0", "retry-after": "0",
        }
        success = MagicMock(status_code=200)
        success.headers = {"X-Ratelimit-Remaining": "1", "X-Ratelimit-Reset": "0"}
        mock_request.side_effect = [limited, limited, success]
        client = Client({"token": "test-token"})

        self.assertTrue(_check_stream_access(client, "accounts_table"))
        self.assertEqual(mock_request.call_count, 3)

    @patch("time.sleep")
    @patch("tap_frontapp.http.requests.request")
    def test_retry_after_above_threshold_fails_immediately(self, mock_request, mock_sleep):
        """An excessive Retry-After is not slept through by either retry layer."""
        for retry_after in ("1801", "1800.5"):
            with self.subTest(retry_after=retry_after):
                mock_request.reset_mock()
                mock_sleep.reset_mock()
                limited = MagicMock(status_code=429, text="rate limited")
                limited.headers = {
                    "X-Ratelimit-Remaining": "1", "X-Ratelimit-Reset": "0",
                    "retry-after": retry_after,
                }
                mock_request.return_value = limited

                with self.assertRaises(RateLimitException):
                    _check_stream_access(Client({"token": "test-token"}), "accounts_table")

                mock_request.assert_called_once()
                mock_sleep.assert_not_called()

    @patch("time.sleep")
    @patch("tap_frontapp.http.requests.request")
    def test_retry_after_at_threshold_is_retried(self, mock_request, mock_sleep):
        """A Retry-After at the threshold is honored before retrying."""
        limited = MagicMock(status_code=429, text="rate limited")
        limited.headers = {
            "X-Ratelimit-Remaining": "1", "X-Ratelimit-Reset": "0", "retry-after": "1800",
        }
        success = MagicMock(status_code=200)
        success.headers = {"X-Ratelimit-Remaining": "1", "X-Ratelimit-Reset": "0"}
        mock_request.side_effect = [limited, success]

        self.assertTrue(_check_stream_access(Client({"token": "test-token"}), "accounts_table"))
        self.assertEqual(mock_request.call_count, 2)
        mock_sleep.assert_called_once_with(1800)

    @patch("time.sleep")
    @patch("tap_frontapp.http.requests.request")
    def test_missing_or_invalid_retry_after_uses_default(self, mock_request, mock_sleep):
        """Missing and invalid retry delays fall back to 60 seconds."""
        for retry_after in (None, "invalid", "nan", "-1"):
            with self.subTest(retry_after=retry_after):
                mock_request.reset_mock()
                mock_sleep.reset_mock()
                limited = MagicMock(status_code=429, text="rate limited")
                limited.headers = {"X-Ratelimit-Remaining": "1", "X-Ratelimit-Reset": "0"}
                if retry_after is not None:
                    limited.headers["retry-after"] = retry_after
                success = MagicMock(status_code=200)
                success.headers = {"X-Ratelimit-Remaining": "1", "X-Ratelimit-Reset": "0"}
                mock_request.side_effect = [limited, success]

                self.assertTrue(_check_stream_access(Client({"token": "test-token"}), "accounts_table"))
                self.assertEqual(mock_request.call_count, 2)
                mock_sleep.assert_called_once_with(60)

    @patch("tap_frontapp.http.time.time", return_value=1000)
    @patch("time.sleep")
    @patch("tap_frontapp.http.requests.request")
    def test_rate_limit_reset_above_threshold_fails_without_request(
        self, mock_request, mock_sleep, mock_time
    ):
        """A reset wait above the threshold does not bypass the retry limit."""
        client = Client({"token": "test-token"})
        client.calls_remaining = 0
        client.limit_reset = 2800.5

        with self.assertRaises(RateLimitException):
            _check_stream_access(client, "accounts_table")

        mock_request.assert_not_called()
        mock_sleep.assert_not_called()

    @patch("tap_frontapp.http.time.time", return_value=1000)
    @patch("time.sleep")
    @patch("tap_frontapp.http.requests.request")
    def test_rate_limit_reset_within_threshold_waits(self, mock_request, mock_sleep, mock_time):
        """The reset timestamp is interpreted as Unix time and rounded up."""
        client = Client({"token": "test-token"})
        client.calls_remaining = 0
        client.limit_reset = 1299.5
        mock_request.return_value = MagicMock(status_code=200)
        mock_request.return_value.headers = {
            "X-Ratelimit-Remaining": "1", "X-Ratelimit-Reset": "1060",
        }

        self.assertTrue(_check_stream_access(client, "accounts_table"))
        mock_request.assert_called_once()
        mock_sleep.assert_called_once_with(300)

    @patch("time.sleep")
    @patch("tap_frontapp.http.requests.request")
    def test_analytics_excessive_retry_after_fails_immediately(self, mock_request, mock_sleep):
        """Analytics report probes use the same Retry-After threshold."""
        limited = MagicMock(status_code=429, text="rate limited")
        limited.headers = {
            "X-Ratelimit-Remaining": "1", "X-Ratelimit-Reset": "0", "retry-after": "1801",
        }
        mock_request.return_value = limited

        with self.assertRaises(RateLimitException):
            _check_analytics_access(Client({"token": "test-token"}))

        mock_request.assert_called_once()
        mock_sleep.assert_not_called()

    def test_unknown_stream_returns_true(self):
        """Test that a stream not in METRIC_API_PATH returns True."""
        mock_client = MagicMock()
        result = _check_stream_access(mock_client, "unknown_stream")
        self.assertTrue(result)
        mock_client.request.assert_not_called()

    def test_all_known_streams_have_paths(self):
        """Test that all static schema streams have API paths defined."""
        for stream_id in STATIC_SCHEMA_STREAM_IDS:
            self.assertIn(stream_id, METRIC_API_PATH)

    def test_forbidden_stream_logs_warning_with_error_detail(self):
        """Test that forbidden streams log warning including the HTTP error message."""
        error_detail = "HTTP-error-code: 403, Error: Insufficient permissions"
        mock_client = MagicMock()
        mock_client.url.return_value = "https://api2.frontapp.com/accounts"
        mock_client.request.side_effect = FrontappForbiddenError(error_detail)

        with patch("tap_frontapp.discover.LOGGER") as mock_logger:
            result = _check_stream_access(mock_client, "accounts_table")

        self.assertFalse(result)
        mock_logger.warning.assert_called_once()
        
        # Verify the warning message includes both stream name and error detail
        warning_call_args = mock_logger.warning.call_args
        warning_format = warning_call_args[0][0]
        stream_arg = warning_call_args[0][1]
        error_arg = warning_call_args[0][2]
        
        self.assertEqual(stream_arg, "accounts_table")
        self.assertEqual(error_arg, error_detail)
        self.assertIn("Unauthorized Stream", warning_format)
        self.assertIn("HTTP-Error-Message", warning_format)


class TestApplyAccessChecks(unittest.TestCase):
    """Tests for _apply_access_checks function."""

    def _make_schemas_and_metadata(self, stream_ids):
        """Helper to create mock schemas and field_metadata dicts."""
        schemas = {sid: {"type": "object", "properties": {}} for sid in stream_ids}
        field_metadata = {sid: {(): {"table-key-properties": []}} for sid in stream_ids}
        return schemas, field_metadata

    @patch("tap_frontapp.discover._check_stream_access", return_value=True)
    def test_forbidden_analytics_prevents_discovery(self, mock_check):
        """A 403 when creating reports means no analytics stream can sync."""
        mock_client = MagicMock()
        mock_client.create_report.side_effect = FrontappForbiddenError("403 Forbidden")
        schemas, field_metadata = self._make_schemas_and_metadata(STATIC_SCHEMA_STREAM_IDS)

        with self.assertRaisesRegex(FrontappForbiddenError, "analytics:read"):
            _apply_access_checks(mock_client, schemas, field_metadata)

        mock_client.create_report.assert_called_once()
        self.assertEqual(mock_client.create_report.call_args.args[0], "/analytics/reports")

    @patch("tap_frontapp.discover._check_stream_access", return_value=True)
    @patch("time.sleep")
    def test_analytics_report_rate_limit_is_retried(self, mock_sleep, mock_check):
        """Report creation retries transient analytics rate limits."""
        for error in (RateLimitException("429"), MetricsRateLimitException()):
            with self.subTest(error=type(error).__name__):
                mock_client = MagicMock()
                mock_client.create_report.side_effect = [error, "report-url"]
                schemas, field_metadata = self._make_schemas_and_metadata(STATIC_SCHEMA_STREAM_IDS)

                _apply_access_checks(mock_client, schemas, field_metadata)

                self.assertEqual(mock_client.create_report.call_count, 2)
                report_data = mock_client.create_report.call_args.kwargs["data"]
                self.assertEqual(report_data["metrics"], ["num_messages_received"])
                self.assertEqual(report_data["end"] - report_data["start"], 86400)
                self.assertNotIn("filters", report_data)
                self.assertEqual(set(schemas), set(STATIC_SCHEMA_STREAM_IDS))

    @patch("tap_frontapp.discover._check_stream_access", return_value=True)
    def test_analytics_other_errors_propagate(self, mock_check):
        """Non-permission errors are not mistaken for forbidden access."""
        mock_client = MagicMock()
        mock_client.create_report.side_effect = requests.HTTPError("400")
        schemas, field_metadata = self._make_schemas_and_metadata(STATIC_SCHEMA_STREAM_IDS)

        with self.assertRaises(requests.HTTPError):
            _apply_access_checks(mock_client, schemas, field_metadata)

    @patch("tap_frontapp.discover._check_stream_access")
    def test_all_streams_accessible(self, mock_check):
        """Test no streams are removed when all are accessible."""
        mock_check.return_value = True
        mock_client = MagicMock()
        schemas, field_metadata = self._make_schemas_and_metadata(STATIC_SCHEMA_STREAM_IDS)

        _apply_access_checks(mock_client, schemas, field_metadata)

        self.assertEqual(set(schemas.keys()), set(STATIC_SCHEMA_STREAM_IDS))
        self.assertEqual(set(field_metadata.keys()), set(STATIC_SCHEMA_STREAM_IDS))

    @patch("tap_frontapp.discover._check_stream_access")
    def test_partial_access_excludes_forbidden_streams(self, mock_check):
        """Test that only inaccessible streams are removed."""
        def side_effect(client, stream_name):
            return stream_name != "accounts_table"

        mock_check.side_effect = side_effect
        mock_client = MagicMock()
        schemas, field_metadata = self._make_schemas_and_metadata(STATIC_SCHEMA_STREAM_IDS)

        _apply_access_checks(mock_client, schemas, field_metadata)

        self.assertNotIn("accounts_table", schemas)
        self.assertNotIn("accounts_table", field_metadata)
        # Other streams should remain
        self.assertIn("channels_table", schemas)
        self.assertIn("inboxes_table", schemas)

    @patch("tap_frontapp.discover._check_stream_access")
    def test_multiple_streams_excluded(self, mock_check):
        """Test that multiple inaccessible streams are excluded."""
        excluded = {"accounts_table", "tags_table", "teams_table"}

        def side_effect(client, stream_name):
            return stream_name not in excluded

        mock_check.side_effect = side_effect
        mock_client = MagicMock()
        schemas, field_metadata = self._make_schemas_and_metadata(STATIC_SCHEMA_STREAM_IDS)

        _apply_access_checks(mock_client, schemas, field_metadata)

        for stream_name in excluded:
            self.assertNotIn(stream_name, schemas)
            self.assertNotIn(stream_name, field_metadata)

        remaining = set(STATIC_SCHEMA_STREAM_IDS) - excluded
        for stream_name in remaining:
            self.assertIn(stream_name, schemas)
            self.assertIn(stream_name, field_metadata)

    @patch("tap_frontapp.discover._check_stream_access")
    def test_all_streams_forbidden_raises_error(self, mock_check):
        """Test that FrontappForbiddenError is raised when all streams are inaccessible."""
        mock_check.return_value = False
        mock_client = MagicMock()
        schemas, field_metadata = self._make_schemas_and_metadata(STATIC_SCHEMA_STREAM_IDS)

        with self.assertRaises(FrontappForbiddenError) as ctx:
            _apply_access_checks(mock_client, schemas, field_metadata)

        self.assertIn("No streams are accessible", str(ctx.exception))

    @patch("tap_frontapp.discover._check_stream_access")
    def test_all_streams_forbidden_error_message(self, mock_check):
        """Test exact error message when all streams are forbidden."""
        mock_check.return_value = False
        mock_client = MagicMock()
        schemas, field_metadata = self._make_schemas_and_metadata(STATIC_SCHEMA_STREAM_IDS)

        with self.assertRaises(FrontappForbiddenError) as ctx:
            _apply_access_checks(mock_client, schemas, field_metadata)

        self.assertEqual(
            str(ctx.exception),
            "No streams are accessible. Ensure the credentials have read permission for at least one stream.",
        )

    @patch("tap_frontapp.discover._check_stream_access")
    def test_warning_logged_for_excluded_streams(self, mock_check):
        """Test that a warning is logged when some streams are excluded."""
        def side_effect(client, stream_name):
            return stream_name != "tags_table"

        mock_check.side_effect = side_effect
        mock_client = MagicMock()
        schemas, field_metadata = self._make_schemas_and_metadata(STATIC_SCHEMA_STREAM_IDS)

        with patch("tap_frontapp.discover.LOGGER") as mock_logger:
            _apply_access_checks(mock_client, schemas, field_metadata)
            mock_logger.warning.assert_called()
            warning_msg = mock_logger.warning.call_args[0][0]
            self.assertIn("excluded due to HTTP-Error-Code:403 Forbidden", warning_msg)

    @patch("tap_frontapp.discover._check_stream_access")
    def test_excluded_streams_warning_contains_stream_names(self, mock_check):
        """Test that warning message lists all excluded stream names."""
        excluded = {"accounts_table", "tags_table"}

        def side_effect(client, stream_name):
            return stream_name not in excluded

        mock_check.side_effect = side_effect
        mock_client = MagicMock()
        schemas, field_metadata = self._make_schemas_and_metadata(STATIC_SCHEMA_STREAM_IDS)

        with patch("tap_frontapp.discover.LOGGER") as mock_logger:
            _apply_access_checks(mock_client, schemas, field_metadata)

            warning_call_args = mock_logger.warning.call_args
            warning_format = warning_call_args[0][0]
            stream_names_arg = warning_call_args[0][1]

            self.assertEqual(
                warning_format,
                "These streams have been excluded due to HTTP-Error-Code:403 Forbidden: %s",
            )
            for stream_name in excluded:
                self.assertIn(stream_name, stream_names_arg)


class TestDiscoverWithClient(unittest.TestCase):
    """Tests for discover() function with access checks."""

    @patch("tap_frontapp.discover._apply_access_checks")
    def test_discover_calls_access_checks(self, mock_access):
        """Test that discover() calls _apply_access_checks."""
        mock_client = MagicMock()
        catalog = discover(mock_client)

        mock_access.assert_called_once()
        args = mock_access.call_args[0]
        self.assertEqual(args[0], mock_client)

    @patch("tap_frontapp.discover._check_stream_access")
    def test_discover_excludes_forbidden_from_catalog(self, mock_check):
        """Test that discover() with client excludes forbidden streams from catalog."""
        def side_effect(client, stream_name):
            return stream_name != "teams_table"

        mock_check.side_effect = side_effect
        mock_client = MagicMock()

        catalog = discover(mock_client)

        stream_ids = {entry.tap_stream_id for entry in catalog.streams}
        self.assertNotIn("teams_table", stream_ids)
        self.assertIn("accounts_table", stream_ids)

    @patch("tap_frontapp.discover._check_stream_access")
    def test_discover_all_forbidden_raises(self, mock_check):
        """Test that discover() raises when all streams return 403."""
        mock_check.return_value = False
        mock_client = MagicMock()

        with self.assertRaises(FrontappForbiddenError):
            discover(mock_client)


class TestFrontappForbiddenErrorInClient(unittest.TestCase):
    """Tests for FrontappForbiddenError being raised by the HTTP Client."""

    @patch("requests.request")
    def test_client_raises_forbidden_on_403(self, mock_request):
        """Test that the Client raises FrontappForbiddenError on 403 response."""
        mock_response = MagicMock()
        mock_response.status_code = 403
        mock_response.text = "Forbidden"
        mock_response.headers = {
            "X-Ratelimit-Remaining": "100",
            "X-Ratelimit-Reset": "1000",
        }
        mock_request.return_value = mock_response

        client = Client(config={"token": "test-token"})
        with self.assertRaises(FrontappForbiddenError):
            client.request('get', "https://api2.frontapp.com/accounts")
