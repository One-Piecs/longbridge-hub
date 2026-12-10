# Hub diagnostic-only baseline
Based on 8a4159e3b3bf7ea896a23e3ef76b153d77a4f9b6. No aggregation or
routing policy change. Stop the existing Hub normally and retain its binary.
Use the same configuration and authentication; never run another instance
on the same port. Example on the Hub host (replace the env-file path):

```sh
LB_HUB_TRACE_FILE="$HOME/hub-soxl-$(date +%Y%m%d-%H%M%S).jsonl" \
LB_HUB_TRACE_SYMBOL=SOXL.US LB_HUB_TRACE_PERIOD=1m \
./longbridge-hub-darwin-arm64 serve --env-file /actual/path/hub.env
```

Use OpenBar cb822d9 for baseline capture; collect both files for 3–5 minutes.
Stop OpenBar, then the diagnostic Hub normally to drain the trace queue.
Restore the original Hub. For remote Hub collect the file on that host.
At and EnqueuedAt are local microseconds, EventAt is exchange seconds.
EnqueuedAt is SDK callback enqueue time, not exchange transmission.
Order is process-local; concurrent rows can be written out of order.
Sequence is connection-local. Connection is a hash of the transient ID.
Written means socket write succeeded, not peer receipt or rendering.
End.Dropped must be zero; no footer means capture may be incomplete.
The capture contains typed market fields only, not raw protobuf or
credentials. Ingress discarded before processing is not captured
individually. No extra subscriptions or network requests. 100,000 record cap.
