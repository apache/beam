---
type: languages
title: "Apache Beam YAML IntervalJoin"
---
<!--
    Licensed to the Apache Software Foundation (ASF) under one or more
    contributor license agreements.  See the NOTICE file distributed with
    this work for additional information regarding copyright ownership.
    The ASF licenses this file to You under the Apache License, Version 2.0
    (the "License"); you may not use this file except in compliance with
    the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
-->

# Beam YAML IntervalJoin

`IntervalJoin` joins records from two inputs when their key fields are equal
and their event timestamps satisfy the inclusive interval:

```
lower_bound <= (right_timestamp - left_timestamp) <= upper_bound
```

For example, `lower_bound: "0s"` and `upper_bound: "15m"` match a left event
with a right event occurring from the same time through 15 minutes later.
Each matching pair is emitted as a record with nested `left` and `right`
fields. Multiple records with the same key produce every matching pair; output
ordering is unspecified.

```yaml
pipeline:
  transforms:
    - type: IntervalJoin
      input:
        left: ReadClicks
        right: ReadOrders
      config:
        key: user_id
        left_timestamp: click_time
        right_timestamp: order_time
        lower_bound: "0s"
        upper_bound: "15m"
        max_buffered_records_per_key: 10000
```

Duration strings use the Beam YAML window-duration units: `ms`, `s`, `m`, `h`,
and `d`. The key and timestamp configuration values are field names present in
the corresponding input records. The inputs must have schema-bearing records
with the same key-field type and must use identical, non-merging windowing
strategies. Each extracted event timestamp must fall within that record's
already-assigned window; assign timestamps and windows before applying the
join.

The transform stores unmatched records in separate per-key, per-window state
buffers. Event-time timers expire a left record after its upper match horizon
and a right record after its lower match horizon. Correct cleanup depends on
the input watermarks representing the configured event-time fields. As with
watermark-driven state cleanup generally, a record arriving after its matching
horizon timer fires cannot match against already-evicted state. State can grow
while an input watermark stalls. Timer deadlines are rounded up to the next
millisecond boundary to avoid early eviction at inclusive interval boundaries,
so state may be retained for up to one additional millisecond.

`max_buffered_records_per_key`, when set, limits the total buffered records
for one key in one window. Exceeding the limit fails the pipeline; it does not
silently discard records. The limit is optional and is not a byte limit.

## Watermark skew and dead-letter output

The Python SDK currently does not expose each input PCollection's actual
watermark to the stateful DoFn used by this transform. Therefore configuring
`max_watermark_skew` is rejected. The transform does not approximate input
watermarks using event timestamps, processing time, or a merged watermark.
Until per-input watermark access is available, `skew_action: dlq`, a DLQ
output, and the `watermark_skew_dropped` metric are not available either.
The YAML example above intentionally omits those unsupported options.

Bounded tests and the controlled TestStream timer path have been run with the
Python DirectRunner. This does not establish broad streaming compatibility;
neither Dataflow nor Flink compatibility is claimed.
