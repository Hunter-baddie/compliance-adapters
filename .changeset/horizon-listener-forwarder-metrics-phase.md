---
'horizon-listener': patch
---

Kafka and SQS forwarding metrics now use the `forward` phase instead of `webhook`, separating their counters and latency histograms from HTTP delivery metrics.
