# Transformation Workstation

Accepted arbitrary JSON records retain their original fields under `payload`. The processor normalizes `dataset`/`type`, converts recognized timestamps to UTC, and creates a Cloudant document with a deterministic `_id`, source event identifier, ingestion time, and pipeline version. The deterministic ID supports safe Kafka replay; a conflicting existing document with different content fails instead of being overwritten.

The transformation is generic because no business mapping or destination schema was provided. Add versioned domain mappings and contract checks before relying on it for a specific PBEL dataset.
