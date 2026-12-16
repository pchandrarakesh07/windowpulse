# WindowPulse

A Java 21 streaming reliability monitor. Feed it request events in arrival order and get one report per service per minute, including exact p95 latency, server errors and an alert decision. Requires only a JDK.

## Replay a synthetic incident

```sh
java WindowPulse.java < demo.csv
java WindowPulse.java --test
```

```csv
start,service,requests,errors,p95_ms,alert
0,cart,20,1,88,true
60,search,2,0,92,false
```

Why does cart alert with a p95 of just 88 ms? The one 820 ms failure sits above the 95th percentile. Its HTTP 503 still brings the error rate to 5%. Tracking both signals catches a failure that a latency-only rule would miss.

## Processing model

```mermaid
flowchart TD
    A[CSV stream] --> B[Validate event]
    B --> C[Advance watermark]
    C --> D[Emit and evict closed minutes]
    D --> E{Window closed?}
    E -->|Yes| F[Count late event]
    E -->|No| G[Deduplicate by service and minute]
    G --> H[Update latency histogram and error count]
```

Each row contains an event ID, Unix second, service, integer latency in milliseconds and HTTP status. Names accept letters, digits, underscores and hyphens. See [the example input](demo.csv). Output goes to stdout, diagnostics to stderr.

* Tumbling windows use half-open intervals. The watermark is the largest valid timestamp seen minus ten seconds. At second 69, a request from second 59 still counts. At 70, the first window closes permanently.
* Within a service and minute, the first valid event for each ID wins. Closed-window arrivals count as late before deduplication. EOF flushes remaining windows.
* Exact nearest-rank p95 uses an ordered frequency map. An alert requires at least 20 requests and either 5% or more HTTP 5xx responses or p95 above 500 ms.
* The sample yields 22 accepted, one duplicate and one late arrival. The test mode checks boundaries, state eviction over 10,000 events and 100 shuffled streams against independently sorted batch results.

## Scaling trade-offs

At most two minutes remain open, but memory still scales with the number of IDs and distinct latencies in them. A histogram update costs O(log D) for D distinct latencies. A report scans at most D bins. The single watermark assumes one input partition with a shared clock. A future-dated event can close windows prematurely. For multiple partitions, track individual watermarks and use the minimum across active partitions. Recovery would require coordinated source offsets and durable state.

[Read the implementation and tests](WindowPulse.java)
