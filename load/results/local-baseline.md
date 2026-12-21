# Local performance baseline

Date: 2026-12-20

This baseline measures the gateway on a development Mac against the local
Cohere-compatible mock. It is useful for comparing code changes; it is not a
claim about production capacity or Cohere's model performance.

## Test shape

- k6 2.4.0, 10 requests/second for 10 seconds
- Mock inference: 75 ms prefill, 16 output tokens, 25 ms per decoded token
- Gateway defaults: 8 active requests and 64 queued requests
- All requests ran locally over HTTP

| Path | Requests | Errors | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Mock directly, JSON | 100 | 0% | 481.63 ms | 490.90 ms | 492.97 ms |
| Gateway, JSON | 101 | 0% | 481.50 ms | 493.73 ms | 497.48 ms |
| Gateway, SSE full stream | 101 | 0% | 484.04 ms | 507.46 ms | 541.08 ms |
| Gateway, SSE first event | 101 | 0% | 76.88 ms | 77.69 ms | 82.93 ms |

The JSON p95 difference between direct mock access and the gateway was about
2.8 ms in this short run. The SSE first event arrived near the configured 75 ms
prefill delay, while full generation remained near the expected 475 ms model
simulation time. Longer runs and multiple load levels are needed before using
these values for capacity planning.
