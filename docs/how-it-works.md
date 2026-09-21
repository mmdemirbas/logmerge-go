---
title: How it works
order: 30
summary: The four stages of a merge — discover, prefetch, merge on a min-heap, format — and why it is fast.
---

> [!TLDR]
> A goroutine per file finds the first timestamp; a min-heap keyed on each file's next timestamp drives a k-way merge; lines are formatted on the way out through a buffered writer. Nothing allocates in the hot path.

## The four stages {#stages}

![Discover, prefetch, merge on a min-heap, format and write](pipeline.svg)

```oku-step-flow
{"steps":[{"t":"Discover","b":"Every path is walked, exclude patterns and aliases applied, archives opened in place. An entry inside an archive is a virtual file, `archive.tar.gz!/entry/name.log`."},{"t":"Prefetch, in parallel","b":"A goroutine per file parses the first timestamp so the merge starts with a full heap. Files with no parseable timestamp are reported and skipped. Parsing state and counters are per file; no shared lock."},{"t":"Merge on a min-heap","b":"One entry per open file, keyed by the next line's timestamp, with the timestamp stored beside the file pointer so a comparison never chases a pointer. The earliest file is popped and streamed until its next line would overtake the heap's next timestamp, then pushed back — O(log k) per switch for k files."},{"t":"Format and write","b":"Timestamp, level and alias prefixes added and originals stripped as asked; the `--since`/`--until` window applied; buffered writes to stdout or `-o`. A line without a timestamp follows its parent line."}]}
```

## Why it is fast {#fast}

```oku-table
{"headers":["Where","What","Effect"],"rows":[["Heap entries","Timestamp stored next to the file pointer","A comparison touches one cache line; no pointer chasing"],["Newline scanning","`bytes.IndexAny`, vectorised (NEON on arm64)","Scans 16–32 bytes per instruction"],["Timestamp parsing","Straight-line code the branch predictor learns","About 6× faster than a bit-trick version, measured"],["Hot path","No allocation per line","GC stays idle during the merge"],["Concurrency","State localised per file, aggregated at the end","Prefetch scales with cores, no mutex"],["Release builds","Profile-guided optimisation (`task build-pgo`, `task dist`)","Inlining and devirtualisation from real CPU profiles"]]}
```

```oku-kpi-grid
{"tiles":[{"num":"1.2 GB/s","label":"in memory, M1 Max"},{"num":"1 GB/s","label":"from disk, M1 Max"},{"num":"6×","label":"timestamp parser vs bit tricks"}]}
```

## Timestamps it understands {#timestamps}

The parser tries a fast ISO 8601 path first, then the other forms. A line whose timestamp is in none of these shapes is not dropped: it follows the last line that had one.

```oku-table
{"headers":["Shape","Example"],"rows":[["ISO 8601 — `T` or a space between date and time, fraction after `.` or `,`, optional `Z`","`2026-03-13T01:21:22.505Z`, `2026-03-13 01:21:22,505`"],["ctime, as syslog and the JVM write it","`Fri Mar 13 01:21:22 UTC 2026`"],["Date, time, then milliseconds after a space","`2026-03-13 01:21:22 505`"]]}
```

Every one is normalised on output to `YYYY-MM-DD HH:MM:SS.nnnnnnnnn`, zero-padded, so columns line up.
