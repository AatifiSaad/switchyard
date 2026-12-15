# API and rate limits

The REST API allows 300 requests per minute per workspace.

Short bursts of up to 50 extra requests are absorbed before throttling starts.

Requests over the limit receive HTTP 429 with a Retry-After header that says how many seconds to wait.

You create API keys under Settings, then Developer, and each key can be limited to read-only access.

Webhook deliveries that fail are retried with exponential backoff for up to 24 hours.
