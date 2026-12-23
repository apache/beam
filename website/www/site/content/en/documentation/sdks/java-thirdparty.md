---
type: languages
title: "Beam 3rd Party Java Extensions"
---
<!--
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->
# Apache Beam 3rd Party Java Extensions

These are some of the 3rd party Java libraries that may be useful for specific applications.

## Parsing HTTPD/NGINX access logs.

### Summary
The Apache HTTPD webserver creates logfiles that contain valuable information about the requests that have been done to
the webserver. The format of these log files is a configuration option in the Apache HTTPD server so parsing this
into useful data elements is normally very hard to do.

To solve this problem in an easy way a library was created that works in combination with Apache Beam
and is capable of doing this for both the Apache HTTPD and NGINX.

The basic idea is that the logformat specification is the schema used to create the line.
This parser is simply initialized with this schema and the list of fields you want to extract.

### Project page
[https://github.com/nielsbasjes/logparser](https://github.com/nielsbasjes/logparser)

### License
Apache License 2.0

### Download
    <dependency>
      <groupId>nl.basjes.parse.httpdlog</groupId>
      <artifactId>httpdlog-parser</artifactId>
      <version>5.0</version>
    </dependency>

### Code example

Assuming a WebEvent class that has a setters setIP, setQueryImg and setQueryStringValues

    PCollection<WebEvent> filledWebEvents = input
      .apply("Extract Elements from logline",
        ParDo.of(new DoFn<String, WebEvent>() {
          private Parser<WebEvent> parser;

          @Setup
          public void setup() throws NoSuchMethodException {
            parser = new HttpdLoglineParser<>(WebEvent.class,
                "%h %l %u %t \"%r\" %>s %b \"%{Referer}i\" \"%{User-Agent}i\" \"%{Cookie}i\"");
            parser.addParseTarget("setIP",                  "IP:connection.client.host");
            parser.addParseTarget("setQueryImg",            "STRING:request.firstline.uri.query.img");
            parser.addParseTarget("setQueryStringValues",   "STRING:request.firstline.uri.query.*");
          }

          @ProcessElement
          public void processElement(ProcessContext c) throws InvalidDissectorException, MissingDissectorsException, DissectionFailure {
            c.output(parser.parse(c.element()));
          }
        })
      );


## Analyzing the Useragent string

### Summary
Parse and analyze the useragent string and extract as many relevant attributes as possible.

### Project page
[https://github.com/nielsbasjes/yauaa](https://github.com/nielsbasjes/yauaa)

### License
Apache License 2.0

### Download
    <dependency>
      <groupId>nl.basjes.parse.useragent</groupId>
      <artifactId>yauaa-beam</artifactId>
      <version>4.2</version>
    </dependency>

### Code example
    PCollection<WebEvent> filledWebEvents = input
        .apply("Extract Elements from Useragent",
          ParDo.of(new UserAgentAnalysisDoFn<WebEvent>() {
            @Override
            public String getUserAgentString(WebEvent record) {
              return record.useragent;
            }

            @YauaaField("DeviceClass")
            public void setDC(WebEvent record, String value) {
              record.deviceClass = value;
            }

            @YauaaField("AgentNameVersion")
            public void setANV(WebEvent record, String value) {
              record.agentNameVersion = value;
            }
        }));

## Error handling and dead letter queues

### Summary
Asgarde simplifies error handling in the transformation steps of Beam pipelines. The Beam
[`ErrorHandler`](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/transforms/errorhandling/ErrorHandler.html)
aggregates bad records into a single dead letter queue, but each transformation step still has to catch its own errors
(a `try/catch` block and a `BadRecordRouter` in each `DoFn`, or `exceptionsInto`/`exceptionsVia`). Asgarde keeps the
fluent style of the `apply` chain: each step catches its errors as `Failure` objects (step name, input element and
exception), gathered for the whole flow.

It accepts the Beam `MapElements` and `FlatMapElements`, and provides `DoFn` classes with built-in error handling
(`MapElementFn`, `FlatMapElementFn`, `FilterFn`...) supporting side inputs and the `DoFn` lifecycle. It can also keep,
in the failures, the element that entered the flow, to replay a failure from the start, and counts the failures per
step with Beam metrics. The Asgarde failures can be converted to `BadRecord`s and added to an `ErrorHandler`, for a
single dead letter queue together with the Beam IOs. Beam is a `provided` dependency: the library isn't tied to a Beam
version. Kotlin extensions are included, and a Python version is available on PyPI
([pasgarde](https://github.com/tosun-si/pasgarde)).

### Project page
[https://github.com/tosun-si/asgarde](https://github.com/tosun-si/asgarde)

Documentation: [https://tosun-si.github.io/asgarde/](https://tosun-si.github.io/asgarde/)

### License
MIT License

### Download
    <dependency>
      <groupId>fr.groupbees</groupId>
      <artifactId>asgarde</artifactId>
      <version>1.4.0</version>
    </dependency>

### Code example
    WithFailures.Result<PCollection<Integer>, Failure> result = CollectionComposer.of(input)
        .apply("Trim", MapElements.into(TypeDescriptors.strings()).via((String value) -> value.trim()))
        .apply("Parse", MapElementFn.into(TypeDescriptors.integers()).via((String value) -> Integer.parseInt(value)))
        .apply("Keep even numbers", FilterFn.by(number -> number % 2 == 0))
        .getResult();

    PCollection<Integer> output = result.output();
    PCollection<Failure> failures = result.failures(); // The failures of all the steps

    // Optional: a single dead letter queue with the Beam IOs using the ErrorHandler.
    errorHandler.addErrorCollection(failures.apply("To bad records", FailureTransforms.toBadRecords()));

## Crypto payment webhook verification and settlement reconciliation

### Summary
`paymos-beam-java` is a zero-runtime-dependency Apache Beam Java SDK extension (Java 17/21, with `beam-sdks-java-core`
declared `provided`) for verifying, deduplicating, reconciling, and aggregating [Paymos](https://paymos.io/) payment
webhook streams across any Beam runner (DirectRunner, Dataflow, Flink, Spark).

It provides four composable `PTransform` implementations with bounded `AtomicCoder` codecs:
`VerifyPaymosWebhooks` (constant-time dual-secret HMAC-SHA256 verification splitting verified events from a scrubbed
dead-letter `PCollection` with Beam `Counter` metrics), `DeduplicatePaymosEvents` (sandbox/live-isolated delivery
deduplication), `ReconcilePaymosInvoiceStates` (monotonic 9-state invoice lifecycle combiner preserving `paid_late`
metadata), and `AggregatePaymosSettlements` (exact arbitrary-precision `BigDecimal` aggregation per asset and network).

### Project page
[https://github.com/Paymos-labs/paymos-beam-java](https://github.com/Paymos-labs/paymos-beam-java)

Documentation: [https://paymos.io/docs/webhooks/verify](https://paymos.io/docs/webhooks/verify)

### License
MIT License

### Download
    <dependency>
      <groupId>io.paymos</groupId>
      <artifactId>paymos-beam-java</artifactId>
      <version>1.0.0</version>
    </dependency>

### Code example
    // Input PCollection<RawWebhookEnvelope> rawDeliveries from your source I/O (e.g., Pub/Sub, Kafka, or Kinesis)
    // PaymosSecretSupplier is serialized and executed on worker JVMs; pass a Serializable
    // secret-manager lookup (e.g., Beam org.apache.beam.sdk.util.Secret) rather than embedding
    // raw signing secrets in pipeline options.
    PCollectionTuple verified = rawDeliveries.apply(
        "VerifyPaymosWebhooks",
        VerifyPaymosWebhooks.withSecretSupplier(secretSupplier)
            .withToleranceSeconds(300L)
            .withExpectedEnvironment("live"));

    PCollection<PaymosDeadLetter> deadLetters =
        verified.get(VerifyPaymosWebhooks.DEAD_LETTERS);

    // FixedWindows(5m) scopes downstream per-window combines (deduplication, reconciliation,
    // and settlement aggregation) to 5-minute buckets. For unbounded streams with cross-boundary
    // retries or long-lived invoice lifecycles (such as paid_late), choose a matching strategy
    // (e.g., longer fixed windows, per-branch windowing such as Sessions applied after
    // deduplication or with Window.remerge(), or stateful DoFn / external state).
    PCollection<VerifiedPaymosEvent> uniqueEvents = verified
        .get(VerifyPaymosWebhooks.VERIFIED_EVENTS)
        .apply("FixedWindows", Window.into(FixedWindows.of(Duration.standardMinutes(5))))
        .apply("DeduplicateEvents", DeduplicatePaymosEvents.create());

    PCollection<ReconciledInvoiceState> invoices = uniqueEvents
        .apply("ReconcileInvoices", ReconcilePaymosInvoiceStates.create());

    PCollection<KV<SettlementKey, SettlementSummary>> settlements = uniqueEvents
        .apply("AggregateSettlements", AggregatePaymosSettlements.onlySettledEvents());
