# Change Log
All notable changes to this project will be documented in this file.
This project adheres to [Semantic Versioning](http://semver.org/).

## [Unreleased]
### Changed
- Bound values are written into Trino statements as typed literals in a single pass over the statement text: numbers as number literals, booleans as `TRUE` or `FALSE`, null as `NULL` and text as single-quoted strings. A `?` inside a string literal, quoted identifier or comment is kept as written.
- Values that contain NUL characters, text that is not valid UTF-8 and non-finite numbers are answered with 400 Bad Request.
- With `DF_SCRIPTING_DISABLE=all`, Trino services use the installed Simba ODBC driver, and host or port values with `;`, `{`, `}` or line breaks are refused (503).

## [0.1.3] - 2026-11-18
- Stability and reliability improvements.
