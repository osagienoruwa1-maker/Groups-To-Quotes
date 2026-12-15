# Groups-To-Quotes

Turn signed WhatsApp Cloud API text messages into business quote drafts. The webhook queues each message in SQLite and replies to Meta immediately. A background worker calls the OpenAI Responses API and stores the resulting draft. Drafts are available through the local CLI for review.

## Run locally

Use Python 3.11 or newer. The app has no third-party dependencies.

Set these variables securely in your environment:

- `META_APP_SECRET` is the Meta App Secret used to validate incoming request signatures.
- `META_WEBHOOK_VERIFY_TOKEN` is a random value you choose and also enter in the Meta webhook settings.
- `OPENAI_API_KEY` authorizes calls to the OpenAI Responses API.
- `OPENAI_MODEL` optionally overrides the default `gpt-4.1-mini`.

Allow outbound HTTPS to `api.openai.com` in restricted environments.

```sh
python3 app.py serve
curl --fail http://127.0.0.1:3000/health
python3 app.py quotes
```

The default listener is `127.0.0.1:3000`. `--host` and `--port` on the `serve` command override it. Keep one server process per database on persistent storage. The default database is `data/quotes.sqlite3`. Set `QUOTE_DB` or pass `--db PATH` before either subcommand to use a different file. The `quotes` command lists the 50 most recent entries and their processing status.

The app accepts signed WhatsApp text events and ignores status updates and non-text messages. It uses WhatsApp message IDs to avoid duplicate quotes on redelivery. The model receives up to 4,000 characters of message text, without the surrounding webhook metadata. Review each draft before sharing it with a customer.

## Tests

```sh
python3 -m unittest -v
LIVE_OPENAI_TEST=1 python3 -m unittest -v test_app.LiveTest
```

The default suite runs over loopback with a simulated OpenAI Responses endpoint. The opt-in test uses the configured OpenAI key and sends a synthetic catering request. It signs a WhatsApp event with the configured Meta App Secret, submits it to a local webhook, and checks that the worker stores a completed draft.

## Connect Meta

For external delivery, host the app behind a public HTTPS reverse proxy that forwards `GET /webhook` and `POST /webhook` and preserves the raw POST body and `X-Hub-Signature-256` header. In the WhatsApp configuration for your Meta app, set that address as the callback URL, enter the matching verify token, and subscribe to the `messages` field. Send a text request from a test account, then use `python3 app.py quotes` to check the result.
