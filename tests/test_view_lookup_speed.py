import csv
import gzip
import tempfile
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from threads_coupang_pipeline.view_lookup_resolver import (  # noqa: E402
    HttpResponse,
    KeepAliveHttpClient,
    decode_http_body,
    plan_blocked_shard_retry,
    probe_lookup_rows,
    shard_blocked_at_start,
)


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    connections = 0
    seen_encodings = []

    def setup(self) -> None:
        type(self).connections += 1
        super().setup()

    def log_message(self, *args) -> None:  # keep test output quiet
        return

    def do_GET(self) -> None:
        type(self).seen_encodings.append(self.headers.get("Accept-Encoding", ""))
        if self.path == "/old":
            self.send_response(301)
            self.send_header("Location", "/post/ONE")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if self.path == "/limited":
            body = b"slow down"
            self.send_response(429, "Too Many Requests")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        body = gzip.compress(b'{"code":"ONE","view_count":1234}')
        self.send_response(200)
        self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class KeepAliveHttpClientTest(unittest.TestCase):
    def setUp(self) -> None:
        _Handler.connections = 0
        _Handler.seen_encodings = []
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def test_reuses_one_connection_and_decodes_gzip(self) -> None:
        client = KeepAliveHttpClient(5, "test-agent")
        try:
            responses = [client.get(f"{self.base}/post/ONE") for _ in range(5)]
        finally:
            client.close()
        self.assertTrue(all(r.status == 200 for r in responses))
        self.assertEqual(responses[0].body, '{"code":"ONE","view_count":1234}')
        self.assertEqual(_Handler.connections, 1)
        self.assertTrue(all("gzip" in value for value in _Handler.seen_encodings))

    def test_follows_redirect_and_reports_final_url(self) -> None:
        client = KeepAliveHttpClient(5, "test-agent")
        try:
            response = client.get(f"{self.base}/old")
        finally:
            client.close()
        self.assertEqual(response.status, 200)
        self.assertEqual(response.final_url, f"{self.base}/post/ONE")

    def test_http_error_keeps_urllib_style_error(self) -> None:
        client = KeepAliveHttpClient(5, "test-agent")
        try:
            response = client.get(f"{self.base}/limited")
        finally:
            client.close()
        self.assertEqual(response.status, 429)
        self.assertEqual(response.error, "HTTP Error 429: Too Many Requests")

    def test_connection_refused_is_request_error(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        client = KeepAliveHttpClient(2, "test-agent")
        response = client.get(f"{self.base}/post/ONE")
        self.assertEqual(response.status, 0)
        self.assertTrue(response.error)
        # Restart a running server so tearDown has something to stop.
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def test_decode_handles_plain_and_broken_gzip(self) -> None:
        self.assertEqual(decode_http_body(b"plain", ""), "plain")
        self.assertEqual(decode_http_body(b"not-gzip", "gzip"), "not-gzip")


class RateLimitBackoffTest(unittest.TestCase):
    ROWS = [
        {"idx": "1", "url": "https://www.threads.com/@fixture/post/ONE"},
        {"idx": "2", "url": "https://www.threads.com/@fixture/post/TWO"},
        {"idx": "3", "url": "https://www.threads.com/@fixture/post/THREE"},
    ]

    def test_backoff_retries_same_row_then_continues(self) -> None:
        calls = []
        sleeps = []

        def fake_fetch(url: str) -> HttpResponse:
            calls.append(url)
            if url.endswith("TWO") and calls.count(url) <= 2:
                return HttpResponse(status=429, body="", final_url=url, error="too_many_requests")
            code = url.rsplit("/", 1)[-1]
            return HttpResponse(status=200, body=f'{{"code":"{code}","view_count":5}}', final_url=url)

        written = []
        results = probe_lookup_rows(
            self.ROWS,
            fetch_func=fake_fetch,
            sleep_seconds=1.0,
            rate_limit_retries=3,
            rate_limit_backoff_seconds=10.0,
            on_result=written.append,
            sleep_func=sleeps.append,
        )

        self.assertEqual([r["view_lookup_status"] for r in results], ["resolved"] * 3)
        self.assertEqual(len(written), 3)
        backoffs = [s for s in sleeps if s >= 10]
        self.assertEqual(len(backoffs), 2)
        self.assertTrue(10 <= backoffs[0] <= 11)
        self.assertTrue(20 <= backoffs[1] <= 22)
        # Request delay doubled twice after the two rate limits (1 -> 2 -> 4).
        self.assertEqual(sleeps[-1], 4.0)

    def test_backoff_exhausted_keeps_stop_behavior(self) -> None:
        sleeps = []

        def fake_fetch(url: str) -> HttpResponse:
            if url.endswith("ONE"):
                return HttpResponse(status=200, body='{"code":"ONE","view_count":5}', final_url=url)
            return HttpResponse(status=429, body="", final_url=url, error="too_many_requests")

        written = []
        results = probe_lookup_rows(
            self.ROWS,
            fetch_func=fake_fetch,
            rate_limit_retries=2,
            rate_limit_backoff_seconds=5.0,
            on_result=written.append,
            sleep_func=sleeps.append,
        )

        self.assertEqual(
            [r["view_lookup_status"] for r in results],
            ["resolved", "rate_limited", "unexecuted_after_rate_limit"],
        )
        self.assertEqual(len(written), 3)
        self.assertEqual(len([s for s in sleeps if s >= 5]), 2)

    def test_delay_recovers_after_clean_rows(self) -> None:
        sleeps = []
        state = {"limited": False}

        def fake_fetch(url: str) -> HttpResponse:
            if url.endswith("/0") and not state["limited"]:
                state["limited"] = True
                return HttpResponse(status=429, body="", final_url=url, error="too_many_requests")
            return HttpResponse(status=200, body="", final_url=url)

        rows = [{"idx": str(i), "url": f"https://www.threads.com/@fixture/post/{i}"} for i in range(6)]
        probe_lookup_rows(
            rows,
            fetch_func=fake_fetch,
            sleep_seconds=1.0,
            rate_limit_retries=1,
            rate_limit_backoff_seconds=30.0,
            rate_limit_recovery_rows=2,
            sleep_func=sleeps.append,
        )
        request_delays = [s for s in sleeps if s < 30]
        # Row 0 (after its retry) and row 1 are the two clean rows, so the delay halves after row 1.
        self.assertEqual(request_delays, [2.0, 1.0, 1.0, 1.0, 1.0])


class BlockedAtStartTest(unittest.TestCase):
    ROWS = RateLimitBackoffTest.ROWS

    def test_first_row_rate_limited_skips_backoff_and_stops(self) -> None:
        sleeps = []
        calls = []

        def fake_fetch(url: str) -> HttpResponse:
            calls.append(url)
            return HttpResponse(status=429, body="", final_url=url, error="too_many_requests")

        results = probe_lookup_rows(
            self.ROWS,
            fetch_func=fake_fetch,
            sleep_seconds=1.0,
            rate_limit_retries=3,
            rate_limit_backoff_seconds=60.0,
            skip_backoff_if_blocked_at_start=True,
            sleep_func=sleeps.append,
        )

        self.assertEqual(
            [r["view_lookup_status"] for r in results],
            ["rate_limited", "unexecuted_after_rate_limit", "unexecuted_after_rate_limit"],
        )
        self.assertEqual(sleeps, [])  # no 60/120/240 s waits on the blocked IP
        self.assertEqual(len(calls), 1)
        self.assertTrue(shard_blocked_at_start(results))

    def test_rate_limit_after_progress_still_backs_off(self) -> None:
        sleeps = []
        calls = []

        def fake_fetch(url: str) -> HttpResponse:
            calls.append(url)
            if url.endswith("TWO") and calls.count(url) == 1:
                return HttpResponse(status=429, body="", final_url=url, error="too_many_requests")
            code = url.rsplit("/", 1)[-1]
            return HttpResponse(status=200, body=f'{{"code":"{code}","view_count":5}}', final_url=url)

        results = probe_lookup_rows(
            self.ROWS,
            fetch_func=fake_fetch,
            sleep_seconds=1.0,
            rate_limit_retries=3,
            rate_limit_backoff_seconds=60.0,
            skip_backoff_if_blocked_at_start=True,
            sleep_func=sleeps.append,
        )

        self.assertEqual([r["view_lookup_status"] for r in results], ["resolved"] * 3)
        self.assertEqual(len([s for s in sleeps if s >= 60]), 1)
        self.assertFalse(shard_blocked_at_start(results))

    def test_plan_lists_only_shards_blocked_from_first_row(self) -> None:
        shards = {
            1: ["rate_limited", "unexecuted_after_rate_limit"],  # blocked at start
            2: ["resolved", "resolved"],
            3: ["resolved", "rate_limited", "unexecuted_after_rate_limit"],  # blocked later
            10: ["rate_limited"],  # one-row shard, blocked
        }
        with tempfile.TemporaryDirectory() as tmp:
            for shard, statuses in shards.items():
                with (Path(tmp) / f"shard-{shard}.csv").open("w", encoding="utf-8", newline="") as f:
                    writer = csv.DictWriter(f, fieldnames=["idx", "url", "view_lookup_status"])
                    writer.writeheader()
                    for i, status in enumerate(statuses):
                        writer.writerow({"idx": i, "url": f"u{i}", "view_lookup_status": status})
            plan = plan_blocked_shard_retry(Path(tmp))

        self.assertEqual(plan["blocked_shards"], [1, 10])
        self.assertTrue(plan["has_retry"])
        self.assertEqual(plan["matrix"], {"include": [{"shard": 1}, {"shard": 10}]})

    def test_plan_without_blocked_shards(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            plan = plan_blocked_shard_retry(Path(tmp))
        self.assertEqual(plan, {"blocked_shards": [], "has_retry": False, "matrix": {"include": []}})


if __name__ == "__main__":
    unittest.main()
