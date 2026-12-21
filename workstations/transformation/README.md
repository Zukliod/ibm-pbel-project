# Transformation Workstation

## Responsibility

Convert validated input into the documented output format while preserving required business meaning.

## Inputs

- Approved records from the **Validation Workstation**.
- Versioned mapping and transformation rules.

## Work to implement

- Apply deterministic, versioned mappings and normalization.
- Handle retries idempotently so a replay does not duplicate output.
- Capture processing metadata and failures without recording sensitive payloads.
- Verify transformed output against the destination contract.

## Handoff

Provide contract-valid output and processing metadata to the **Delivery Workstation**.

## Current status

Task brief only. No transformation service or workload is implemented.
