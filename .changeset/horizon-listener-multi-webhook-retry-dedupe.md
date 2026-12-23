---
'horizon-listener': patch
---

Successful `MultiWebhookSender` targets are skipped when an event is retried, and failed targets are dead-lettered once after the listener exhausts event retries.
