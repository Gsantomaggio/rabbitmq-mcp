# ADR 0003: Authorization is enforced in `SecurityPolicy`, not by the LLM or client
Status: accepted. Every tool runs inside `AppContext.invocation(...)`, which applies rate limit,
vhost/resource allowlists, category switches, audit and metrics. Destructive tools need
`allow_destructive_operations`, an entry in `destructive_operation_allowlist`, AND `confirm=<exact resource name>`.
Defaults: read-only. Non-loopback Streamable HTTP without bearer auth fails config validation.
