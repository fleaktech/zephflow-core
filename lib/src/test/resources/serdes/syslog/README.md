# Syslog recognition sources

These inputs retain the original text. Source URLs and line numbers accompany the structural and control records. `manifest.json` pins source commits and SHA-256 values.

- `structural-cases.json`: 16 original examples from integration fixtures, manufacturer documentation and the unchanged Data Lens scenario. These are not all captured traffic.
- `Linux_2k.log`, `Mac_2k.log`, `OpenSSH_2k.log`: 6000 records published by Loghub. Their original README files describe collection from running systems. This is a traditional-header regression corpus, not a population-wide coverage percentage.
- `other-format-controls.jsonl`: 228 unchanged records: 177 complete JSON documents, 19 Apache, 11 ProxySG and 21 Nginx records. `payload-controls.json` contains 38 unchanged source records without recognized syslog envelopes.
- `customer-feed.log` and `customer-feed-100.log`: byte-for-byte copies from the original Data Lens scenario generator (seed 20261119). The full file has 2500 JSON, 1000 CEF, 1000 plain syslog and 25 malformed UTF-8 messages. The 100-record file has 56 JSON, 18 CEF and 26 plain syslog. The ASA severity expression matches 150 of the full 1000, and 1 of the small 26. The malformed messages must be read as bytes, not decoded with replacement characters.
- `timestamp-tokens.json`: two unchanged literals from lines 149 and 152 of the accompanying upstream syslog-ng test source. They are timestamp unit-test inputs, not fabricated complete log messages. The original source is https://raw.githubusercontent.com/syslog-ng/syslog-ng/170a0643aa5c3988782c33e9c44b699ca57e4b03/lib/timeutils/tests/test_scan_timestamp.c.

Classifier outputs from the analytical model are not used as test expectations.

`structured-data-tokens.json` retains eight original SD literals from the accompanying syslog-ng parser tests, with source test names and lines. They test boundaries directly, without constructing complete messages. Closed unquoted blocks retain an unknown message boundary under the approved tolerance; unterminated quoted values and missing closing brackets fail. Original source: https://raw.githubusercontent.com/syslog-ng/syslog-ng/170a0643aa5c3988782c33e9c44b699ca57e4b03/modules/syslogformat/tests/test_syslog_format.c.

`citrix_netscaler_waf-54527f7b08.log` is the unchanged 10-line Elastic fixture at https://raw.githubusercontent.com/elastic/integrations/337d3bb6b94b1c790428cab9c3718f76d576b67e/packages/citrix_waf/data_stream/log/_dev/test/pipeline/test-citrix-waf-cef.log. Line 2 contains unescaped equals signs in its URL extension value and remains plain syslog; the other 9 retain CEF payloads.

`header-variant-cases.json` retains 35 original integration-fixture records from the existing comparison corpus: 9 with a named facility/severity prefix and no timestamp, 12 with a month timestamp directly followed by a CSV-shaped message, and 14 with the literal `<IP>` placeholder after a month timestamp. Source text, event boundaries, URLs and line references are preserved. These guard the documented tolerance independently of producer-specific payload fields; they are not claimed to be captured traffic.
