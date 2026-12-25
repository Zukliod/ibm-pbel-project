# Ingestion Workstation

The Python API has two explicit input modes:

- **Local file mode** accepts an operator-selected JSON object/array or NDJSON file. Input is sent to the local API and is not sent to IBM Cloud.
- **IBM Cloud mode** consumes up to `ES_MAX_RECORDS` UTF-8 JSON messages from the configured Event Streams topic using SASL PLAIN over TLS. The operator starts each bounded batch from the dashboard.

All six Event Streams and Cloudant settings must be present to enable IBM Cloud mode. Partial settings are reported as a configuration error; no built-in records or automatic local fallback are used. Malformed message bytes are surfaced as rejected records without logging message content.

Kafka offsets are committed only after the whole batch validates and all Cloudant writes succeed. Rejected messages remain available for retry, so persistent invalid data can block offset progress until the source record is fixed. There is not yet a quarantine topic or dead-letter store.
