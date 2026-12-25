# Delivery Workstation

IBM Cloud mode obtains an IBM IAM bearer token from `CLOUDANT_API_KEY` at runtime and writes deterministic document IDs to the pre-created `CLOUDANT_DATABASE` using the HTTPS Cloudant API. TLS certificate verification is enabled. Identical replayed documents are treated as already delivered; conflicting content under the same ID is reported as a delivery failure. Kafka offsets advance only after all batch writes succeed.

The dashboard output and activity reflect the current application process's latest backend run. Cloudant stores accepted documents durably; recent activity and the output export buffer are in memory and reset on process restart. Local mode writes to memory only and never contacts Cloudant.
