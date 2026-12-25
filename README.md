# IBM PBEL Secure Data Pipeline Workstation

The workstation now runs a Python HTTP API and dashboard. Local mode processes a file selected by the operator; IBM Cloud mode consumes a bounded batch from IBM Event Streams, validates and normalizes each JSON record, then writes accepted documents to IBM Cloudant. The UI displays backend run results and does not invent service status or sample output.

## Local development

Install Python 3.10+ and run:

```powershell
pip install -r requirements.txt
python app.py
```

Open `http://localhost:8080`. With no IBM Cloud settings, the app is in **LOCAL FILE** mode. Select a JSON file (one object or an array of objects) or newline-delimited JSON (`.ndjson` / `.jsonl`) and run it. The app validates and normalizes those actual records and holds the transformed output in memory for export. It does not generate fixtures, contact IBM Cloud, or persist the local output after the process stops.

Each input record must be a non-empty JSON object of at most 1 MiB. Records may have any business fields. The processor preserves the full object in `payload`, uses `event_id`, `id`, or `_id` as an identifier when available (otherwise derives a stable hash), normalizes `dataset` or `type`, and normalizes an optional ISO 8601 or Unix timestamp. A local upload is limited to 1,000 records and 10 MiB.

## IBM Cloud mode

Create Event Streams and Cloudant service credentials in IBM Cloud, create the destination Cloudant database, and set all required environment variables. Do not commit credentials. For local shell usage, set them in the process environment; for Code Engine, create a Code Engine secret and map its keys to the corresponding environment variables.

| Variable | Required | Meaning |
| --- | --- | --- |
| `ES_KAFKA_BROKERS` | Yes | Comma-separated Event Streams SASL broker addresses |
| `ES_TOPIC` | Yes | Input topic containing UTF-8 JSON messages |
| `ES_API_KEY` | Yes | Event Streams API key |
| `CLOUDANT_URL` | Yes | Cloudant HTTPS service root URL, without credentials or database path |
| `CLOUDANT_DATABASE` | Yes | Existing destination database name |
| `CLOUDANT_API_KEY` | Yes | IBM Cloud IAM API key with permission to write to that database |
| `ES_KAFKA_USERNAME` | No | SASL PLAIN username; defaults to `token` |
| `ES_GROUP_ID` | No | Consumer group; defaults to `pbel-workstation` |
| `ES_MAX_RECORDS` | No | Maximum records per manual run (1–1,000; defaults to 100) |
| `ES_POLL_TIMEOUT_SECONDS` | No | Kafka batch poll timeout (0.1–30; defaults to 3) |
| `PORT` | No | HTTP listen port; defaults to 8080 |

Copy `.env.example` only as a variable-name reference; its values are intentionally blank. Partial IBM Cloud configuration is reported as an error and never falls back to local mode. Event Streams uses SASL PLAIN over TLS (`SASL_SSL`). Cloudant IAM tokens are obtained at runtime from the API key; TLS certificate verification remains enabled.

The Event Streams input contract is UTF-8 JSON objects. The processor preserves each original object, applies generic validation (JSON object, size, identifier, dataset, and optional timestamp checks), and emits a normalized Cloudant document with a deterministic ID. No domain-specific schema was provided, so this implementation does not claim business-rule validation. Add the actual schema and its required fields before treating generic validation as business approval.

Kafka offsets are committed only after every record in the fetched batch validates and Cloudant delivery succeeds. Invalid records and delivery failures are visible in run results and are not marked successful; offsets remain uncommitted so the messages can be retried. Successful writes use deterministic IDs and are checked for identical content on replay. There is no quarantine/dead-letter store yet; a persistent rejection workflow should be agreed before production use.

Dashboard activity and batch summaries are held in application memory. Cloudant is the durable store for successfully delivered documents. The processor does not verify IBM Cloud account-level controls such as private networking, least-privilege policy design, encryption-at-rest/key-management configuration, audit retention, or incident response. Review and enforce these in the IBM Cloud account. Keep the Code Engine app private or place it behind an authenticated gateway before exposing the dashboard, because this app does not implement end-user login.

## Tests

```powershell
python -m unittest discover -s tests -v
```

## Container

Build and run locally:

```powershell
docker build -t pbel-workstation:local .
docker run --rm -p 8080:8080 pbel-workstation:local
```

For IBM Cloud deployment, build and push this image to IBM Cloud Container Registry, then create an IBM Code Engine application from that image with port `8080`. Configure all six required service values through a Code Engine secret mapped to environment variables; never pass keys in the image build or commit them. Create the Cloudant database before starting the app. Use a private Code Engine application or authenticated gateway for the dashboard, and configure required VPC/private service connectivity in the IBM Cloud project. Keep the application to one active instance while run history is process-local; a shared durable activity store is not implemented. The Docker image includes the UI, Python API, and Event Streams Kafka client.

## Project structure

```text
ibm-pbel-project/
|-- app.py
|-- connectors.py
|-- pipeline.py
|-- Dockerfile
|-- requirements.txt
|-- .env.example
|-- frontend/
|-- tests/
`-- workstations/
```
