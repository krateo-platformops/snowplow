## 2026-12-24 — a negative number in a CSV export is a number again (#2008)

The CSV export puts an apostrophe in front of a text that begins with `=`, `+`, `-`, `@`, a tab or a
carriage return, so that a spreadsheet does not run it as a formula. A table's amounts are text in the
export, so `-1.5000` arrived as `'-1.5000`, and a spreadsheet left it out of a sum.

A text that is entirely a plain decimal number (`^-?[0-9]+(\.[0-9]+)?$`) is now exported as it is.
Everything else keeps the apostrophe, for example `-1+1`, `+1` and `-1.5=A1`.
