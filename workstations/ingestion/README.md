# Ingestion Workstation

## Responsibility

Receive source events or files and stage them for the pipeline without changing their meaning.

## Inputs

- Approved source system and event/file format.
- Source identity and connection configuration.

## Work to implement

- Authenticate to the approved source.
- Receive data over the approved network path and preserve source metadata.
- Record batch or event identifiers so intake can be traced.
- Reject or quarantine malformed envelopes without exposing sensitive payloads in logs.

## Handoff

Provide a staged batch and intake metadata to the **Validation Workstation**.

## Current status

Task brief only. No connector or IBM Cloud integration is implemented.
