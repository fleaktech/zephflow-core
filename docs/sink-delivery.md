# Sink delivery

Generated from the declaration next to each sink. To update it, run
`./gradlew :lib:test --tests '*SinkDeliveryContractTest' -DsinkDelivery.update=true`.

A job that sets `SINK_SPILL_AFTER_MS` gives every sink without store-and-forward a local disk
queue; this table describes sinks without it.

An empty last cell means that no such failure is known. Under "not yet verified" there may
still be one.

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
| kafkasink | WAIT_FOR_ACK, acks=0 or 1 in properties | best-effort | up to 64 MiB | no | yes |  | a record a broker accepts and then loses; with acks=0 also one it never receives or refuses |
| kafkasink | WAIT_FOR_ACK, storeAndForwardEnabled | not yet verified | up to 64 MiB | 1024 MiB by default, then new records are dropped as errors | yes |  | an error Kafka does not retry, such as a refused login or topic |
| kafkasink | FIRE_AND_FORGET | best-effort | up to 64 MiB | no | yes |  | any failed send, or a record still in memory when the worker stops |
| kinesissink |  | not yet verified | no | no | yes |  |  |
| pubsubsink |  | not yet verified | no | no | yes |  |  |
| s3sink | default | at-least-once | up to 10,000 records or 10 s | no | yes | S3SinkCrashTest |  |
| s3sink | storeAndForwardEnabled | not yet verified | up to 10,000 records or 10 s | 1024 MiB by default, then new records are dropped as errors | yes |  |  |
| smtpsink |  | not yet verified | no | no | yes |  |  |
| splunkhecsink | default | not yet verified | up to 500 records or 10 s | no | yes |  | any refusal other than 429 or 5xx, such as a refused token (401, 403), a wrong URL (404) or a refused index (400) |
| splunkhecsink | storeAndForwardEnabled | not yet verified | up to 500 records or 10 s | 1024 MiB by default, then new records are dropped as errors | yes |  | a refused data channel (400 with code 10 or 11) |
| sqssink |  | not yet verified | no | no | yes |  |  |
| stdout |  | not yet verified | no | no | yes |  |  |
| timescaledbsink |  | not yet verified | no | no | yes |  |  |
| zerobussink | default | not yet verified | no | no | yes |  |  |
| zerobussink | storeAndForwardEnabled | not yet verified | no | 1024 MiB by default, then new records are dropped as errors | yes |  |  |
