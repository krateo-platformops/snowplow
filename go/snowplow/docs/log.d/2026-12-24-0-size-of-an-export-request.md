## 2026-12-24 — an export request stays below the collector's limit

A collector takes a log export request up to a size (8 MiB in Krateo's collectors). Snowplow now sends a batch as several requests when its encoded size would pass 7.5 MiB. The records keep their order, each is sent once, and a part that is refused or not answered does not hold back the others: each has the whole export timeout for itself.

A text value of an audit record has at most 4096 bytes, cut at the start of a character. `krateo.request.source_ips` holds the last 32 addresses. A record that is still above 120,000 bytes has its largest values shortened until it fits; who, what, the target and the outcome stay. A value of a format that cannot be cut is left out. The end of the record's body names the keys that were shortened, with the bytes a text had and the entries a list had: `… (value_length: krateo.request.uri 9014)`.
