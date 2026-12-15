import hashlib
import hmac
import json
import os
import tempfile
import threading
import time
import unittest
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from app import OpenAIQuotes, QuoteError, QuoteStore, WebhookServer, quote_worker


TEST_MESSAGE = "Please quote catering for 20 people, budget USD 300."


def event():
    return json.dumps({
        "object": "whatsapp_business_account",
        "entry": [{"changes": [{"field": "messages", "value": {
            "messages": [{"id": "wamid.synthetic-smoke", "type": "text",
                          "text": {"body": TEST_MESSAGE}}]
        }}]}],
    }).encode()


@contextmanager
def running(server):
    with server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


def webhook_request(url, secret, body):
    signature = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return Request(
        url + "/webhook", data=body,
        headers={"X-Hub-Signature-256": f"sha256={signature}", "Content-Type": "application/json"},
    )


def request_json(request):
    with urlopen(request, timeout=5) as response:
        return json.load(response)


@contextmanager
def running_worker(store, openai):
    stop = threading.Event()
    worker = threading.Thread(target=quote_worker, args=(store, openai, stop))
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join()


def wait_for_result(store, timeout=5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rows = store.recent()
        if rows and rows[0]["state"] in {"complete", "failed"}:
            return rows[0]
        time.sleep(0.05)
    raise AssertionError("No quote result was saved before the timeout")


@unittest.skipUnless(os.environ.get("LIVE_OPENAI_TEST") == "1", "live API test is opt-in")
class LiveTest(unittest.TestCase):
    def test_signed_webhook_generates_live_quote(self):
        secret = os.environ["META_APP_SECRET"]
        openai = OpenAIQuotes(os.environ["OPENAI_API_KEY"], os.environ.get("OPENAI_MODEL", "gpt-4.1-mini"))
        with tempfile.TemporaryDirectory() as folder:
            store = QuoteStore(Path(folder) / "quotes.sqlite3")
            with running(WebhookServer(("127.0.0.1", 0), store, secret, "local-test-token")) as url:
                with running_worker(store, openai):
                    self.assertEqual(request_json(webhook_request(url, secret, event()))["queued"], 1)
                    result = wait_for_result(store, timeout=95)
                    self.assertEqual(result["state"], "complete", result["error"])
                    self.assertTrue(result["quote"].strip())


class WebhookTests(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.store = QuoteStore(Path(folder) / "quotes.sqlite3")
        server = WebhookServer(("127.0.0.1", 0), self.store, "test-secret", "verify-token")
        self.url = self.enterContext(running(server))

    def test_meta_challenge_and_wrong_token(self):
        query = {"hub.mode": "subscribe", "hub.verify_token": "verify-token", "hub.challenge": "0123"}
        with urlopen(self.url + "/webhook?" + urlencode(query), timeout=5) as response:
            self.assertEqual(response.read(), b"0123")
        query["hub.verify_token"] = "wrong-token"
        with self.assertRaises(HTTPError) as error:
            urlopen(self.url + "/webhook?" + urlencode(query), timeout=5)
        self.assertEqual(error.exception.code, 403)

    def test_bad_signature_is_rejected(self):
        with self.assertRaises(HTTPError) as error:
            request_json(webhook_request(self.url, "wrong-secret", event()))
        self.assertEqual(error.exception.code, 401)
        self.assertEqual(self.store.recent(), [])

    def test_bad_json_is_rejected(self):
        with self.assertRaises(HTTPError) as error:
            request_json(webhook_request(self.url, "test-secret", b"{"))
        self.assertEqual(error.exception.code, 400)
        self.assertEqual(self.store.recent(), [])

    def test_non_message_event_is_acknowledged(self):
        body = b'{"object":"whatsapp_business_account","entry":[]}'
        self.assertEqual(request_json(webhook_request(self.url, "test-secret", body))["queued"], 0)

    def test_signed_event_generates_one_quote(self):
        calls = []

        class FakeOpenAI(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                calls.append((self.path, self.headers["Authorization"], body))
                result = {
                    "status": "completed",
                    "output": [{"type": "message", "role": "assistant",
                                "content": [{"type": "output_text", "text": "Draft quote: catering for 20."}]}],
                }
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps(result).encode())

            def log_message(self, format, *args):
                pass

        with running(ThreadingHTTPServer(("127.0.0.1", 0), FakeOpenAI)) as api:
            openai = OpenAIQuotes("test-key", "gpt-4.1-mini", api + "/v1/responses")
            with running_worker(self.store, openai):
                for queued in (1, 0):
                    request = webhook_request(self.url, "test-secret", event())
                    self.assertEqual(request_json(request), {"received": True, "queued": queued})
                self.assertEqual(wait_for_result(self.store), {
                    "message_id": "wamid.synthetic-smoke", "state": "complete",
                    "quote": "Draft quote: catering for 20.", "error": None,
                })
        self.assertEqual(len(calls), 1)
        path, authorization, payload = calls[0]
        self.assertEqual(path, "/v1/responses")
        self.assertEqual(authorization, "Bearer test-key")
        self.assertEqual(payload["input"], TEST_MESSAGE)
        self.assertIs(payload["store"], False)

    def test_queue_survives_restart_and_respects_retry_limit(self):
        request_json(webhook_request(self.url, "test-secret", event()))
        self.assertEqual(self.store.claim()["attempts"], 0)
        recovered = QuoteStore(self.store.path)
        recovered.recover()
        for attempts in range(3):
            job = recovered.claim()
            self.assertEqual(job["attempts"], attempts)
            recovered.fail(job, QuoteError("OpenAI returned HTTP 429", retry=True))
            self.assertIsNone(recovered.claim())
            with recovered.connection() as db:
                db.execute("UPDATE quotes SET next_attempt = 0")
        self.assertEqual(recovered.recent()[0]["state"], "failed")


if __name__ == "__main__":
    unittest.main()
