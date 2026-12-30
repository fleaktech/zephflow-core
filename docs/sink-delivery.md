# Sink delivery

Generated from the declaration next to each sink. To update it, run
`./gradlew :lib:test --tests '*SinkDeliveryContractTest' -DsinkDelivery.update=true`.

A job that sets `SINK_SPILL_AFTER_MS` gives every sink without store-and-forward a local disk
queue; this table describes sinks without it.

The last column lists failures of the worker, the network or the destination. Every sink also
gives up on a record that can't be encoded or that the destination refuses for its content. On
an at-least-once row, an empty cell means that no such failure is known. On a "not yet
verified" row, it means that the sink has not been checked, not that it is safe.

Giving up means that the sink reports the record as an error, which a dead-letter queue can
keep if one is configured. These records never get there: what `FIRE_AND_FORGET` loses after
the sink has returned, what a broker loses with `acks` 0 or 1, and what is rejected while
store-and-forward replays it.

| Sink | Mode | Guarantee | Buffers by default | Store-and-forward | Duplicates possible | Crash test | Gives records up on |
|---|---|---|---|---|---|---|---|
| azureblobsink |  | not yet verified | up to 10,000 records or 10 s | no | yes |  |  |
| azureeventhubsink |  | not yet verified | no | no | yes |  |  |
| azuremonitorsink |  | not yet verified | no | no | yes |  |  |
| clickhousesink |  | not yet verified | no | no | yes |  |  |
| databrickssink |  | not yet verified | up to 10,000 records or 30 s | no | yes |  | a COPY INTO that fails after its validation, or any with force=true |
| elasticsearchsink |  | not yet verified | no | no | yes |  |  |
| gcssink |  | not yet verified | no | no | yes |  |  |
| influxdbsink |  | not yet verified | no | no | yes |  |  |
| jdbcsink |  | not yet verified | no | no | yes |  |  |
| kafkasink | WAIT_FOR_ACK (default) | at-least-once | up to 64 MiB | no | yes | KafkaSinkCrashTest |  |
| kafkasink | WAIT_FOR_ACK, acks=0 or 1 in properties | best-effort | up to 64 MiB | no | yes |  | a record a broker accepts and then loses; with acks=0 also one it refuses or never receives |
| kafkasink | WAIT_FOR_ACK, storeAndForwardEnabled | not yet verified | up to 64 MiB | 1024 MiB by default, then new records are dropped as errors | yes |  | an error Kafka does not retry, such as a refused login or topic; with acks=0 or 1 in properties also a record a broker accepts and then loses, and with acks=0 one it refuses or never receives |
| kafkasink | FIRE_AND_FORGET | best-effort | up to 64 MiB | no | yes |  | any failed send, a record a broker accepts and then loses (acks=1 by default), or a record in memory when the worker crashes, or stops before it is sent |
| kinesissink |  | not yet verified | no | no | yes |  |  |
| pubsubsink |  | not yet verified | no | no | yes |  |  |
| s3sink | default | at-least-once | up to 10,000 records or 10 s | no | yes | S3SinkCrashTest |  |
| s3sink | storeAndForwardEnabled | not yet verified | up to 10,000 records or 10 s | 1024 MiB by default, then new records are dropped as errors | yes |  |  |
| smtpsink |  | not yet verified | no | no | yes |  |  |
| splunkhecsink | default | not yet verified | up to 500 records or 10 s | no | yes |  | a refusal other than 429 or 5xx that is not about one record or the batch's size, such as a refused token (401, 403), a wrong URL (404) or a refused index (400) |
| splunkhecsink | storeAndForwardEnabled | not yet verified | up to 500 records or 10 s | 1024 MiB by default, then new records are dropped as errors | yes |  | a refused data channel (400 with code 10 or 11), or an index the record itself sets |
| sqssink |  | not yet verified | no | no | yes |  |  |
| stdout |  | not yet verified | no | no | yes |  |  |
| timescaledbsink |  | not yet verified | no | no | yes |  |  |
| zerobussink | default | not yet verified | no | no | yes |  |  |
| zerobussink | storeAndForwardEnabled | not yet verified | no | 1024 MiB by default, then new records are dropped as errors | yes |  |  |
