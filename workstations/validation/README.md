# Validation Workstation

The current generic validator checks that each record is a non-empty JSON object no larger than 1 MiB, contains JSON-safe values, has a usable `event_id`/`id`/`_id` (or can receive a stable hash), has a usable `dataset`/`type` (defaulting to `events`), and has a valid optional timestamp. ISO 8601 timestamps require a timezone; Unix seconds and milliseconds are also accepted. Rejection reasons and counts are returned to the dashboard without including record payloads.

This is structural validation, not a business schema. No PBEL domain schema or quality thresholds were supplied, so none are fabricated. Rejected Kafka records are not marked successful and leave offsets uncommitted; persistent rejection records therefore need operator remediation. A durable quarantine workflow remains future work.
