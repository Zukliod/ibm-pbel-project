# Security Governance Workstation

The connector implementation requires Event Streams SASL over TLS and Cloudant HTTPS with certificate validation. API keys are read only from process environment (or Code Engine secret-to-environment bindings), are not returned by the API, and are not written to activity logs. The dashboard reports connector TLS/authentication checks only after successful backend operations.

The application does not verify IBM Cloud IAM policy scope, private networking, encryption-at-rest or Key Protect configuration, audit/retention settings, or incident-response ownership. It also does not implement end-user login. Deploy the dashboard privately or behind an authenticated gateway, provision least-privilege service credentials, and verify those account-level controls separately before production use.
