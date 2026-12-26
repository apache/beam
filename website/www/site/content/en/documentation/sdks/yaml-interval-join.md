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
fields. Reference the transform by name to use its single output in YAML.
When naming the IntervalJoin provider's output explicitly, use `out`.
Multiple records with the same key produce every matching pair in each shared
window. Output ordering is unspecified.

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

Durations accept numeric seconds and signed strings with units `ms`, `s`, `m`,
`h`, or `d`, such as `"-5s"`. The key and timestamp configuration values
are field names present in the corresponding input records. The inputs must
have schema-bearing records with the same key-field type and use identical,
non-merging windowing strategies. Set `windowing` alongside `config` to apply
the same windowing to both inputs. Each configured event timestamp must fall
within the record's assigned window and be at or after its incoming Beam
timestamp. The output timestamp is the later of the two configured event
timestamps.

The transform stores records in separate per-key, per-window state buffers.
When allowed lateness is zero, event-time timers expire left records after
their upper match horizon and right records after their lower match horizon.
Those deadlines round up to a millisecond boundary and are capped at the
window's maximum timestamp. With positive allowed lateness on the input
windowing strategies, records stay buffered until window end plus allowed
lateness so eligible late arrivals can still match. The terminal timer
clears the join state for the key and window. Set allowed lateness on the
input windowing strategies in Python. The YAML `windowing` syntax currently
has no allowed lateness option. State can grow while an input watermark
stalls.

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
