# Validation Workstation

## Responsibility

Decide whether each ingested record meets the agreed schema and data-quality rules.

## Inputs

- Staged batch and intake metadata from the **Ingestion Workstation**.
- Versioned schema and validation rules.

## Work to implement

- Check schema version, required fields, types, and permitted values.
- Apply documented quality thresholds and produce clear failure reasons.
- Keep rejected records separate from approved records.
- Report counts and rule results without logging sensitive field values.

## Handoff

Send approved records to the **Transformation Workstation** and quarantined records to the configured review process.

## Current status

Task brief only. Validation is represented by sample indicators in the frontend demo.
