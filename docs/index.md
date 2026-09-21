---
title: LogMerge
eyebrow: Command-line tool · Go
subtitle: Many log files in, one stream out — ordered by time, at about 1 GB/s.
order: 1
summary: What LogMerge does, what comes out, and where to go next.
---

> [!TLDR]
> Give it directories, files and archives; it writes every line in timestamp order, each still traceable to its file, with stack traces kept under the line that raised them.
>
> - Reads `.gz`, `.bz2`, `.xz`, `.zip` and `.tar.*` in place
> - Normalises timestamps of many shapes to one width
> - About 1 GB/s from disk on an M1 Max

## The problem it solves {#problem}

A distributed job leaves its story scattered across driver logs, executor logs, sidecar logs, rotated files and `.gz` archives. Reading them one at a time means reconstructing the timeline in your head. LogMerge reads them all at once and writes the timeline.

![Three log files merged into one chronological stream](merge.svg)

*Every line in timestamp order; the colour bar is the source file; the stack trace travels with its `ERROR` line.*

## What comes out {#output}

With `-b` a header marks every switch between source files, and lines without a timestamp of their own follow the line before them:

```text
--- auth-service.log ---
2026-03-13 01:21:22.000000000 [INFO] User "admin" logged in from 192.168.1.5
2026-03-13 01:21:22.105000000 [DEBUG] Initializing session cache...
--- database.log ---
2026-03-13 01:21:22.500000000 [INFO] Query: SELECT * FROM users WHERE id = 1
2026-03-13 01:21:22.505000000 [ERROR] Connection timeout:
at db.connector.connect (connection.go:45)
at main.main (main.go:12)
caused by: context deadline exceeded
--- auth-service.log ---
2026-03-13 01:21:23.000000000 [INFO] Session expired for user "guest"
```

```oku-kpi-grid
{"tiles":[{"num":"1 GB/s","label":"from disk, M1 Max"},{"num":"0","label":"allocations in the hot path"},{"num":"8","label":"archive formats read in place"}]}
```

## Where to go next {#next}

```oku-compare-grid
{"cards":[{"t":"Install","b":"Binaries for Linux and macOS, or go install.","href":"install.html"},{"t":"Usage","b":"Selecting files, shaping the output, every flag, YAML.","href":"usage.html"},{"t":"How it works","b":"Discover, prefetch, merge on a min-heap, format.","href":"how-it-works.html"},{"t":"Source","b":"github.com/mmdemirbas/logmerge — MIT.","href":"https://github.com/mmdemirbas/logmerge"}]}
```
