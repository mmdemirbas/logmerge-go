---
title: Install
order: 10
summary: Pre-built binaries, go install, and the two commands to try first.
---

> [!TLDR]
> Download a binary from GitHub Releases or `go install github.com/mmdemirbas/logmerge/cmd/logmerge@latest`; then `logmerge ./logs -o merged.log`.

## Pre-built binaries {#binaries}

Every release publishes binaries for Linux, macOS and Windows on amd64 and arm64, built with profile-guided optimisation.

```oku-table
{"headers":["Platform","Command"],"rows":[["Linux amd64","`curl -L -o logmerge https://github.com/mmdemirbas/logmerge/releases/latest/download/logmerge-linux-amd64 && chmod +x logmerge`"],["macOS Apple Silicon","`curl -L -o logmerge https://github.com/mmdemirbas/logmerge/releases/latest/download/logmerge-darwin-arm64 && chmod +x logmerge`"],["Other","Pick the file for your OS and architecture on the [releases page](https://github.com/mmdemirbas/logmerge/releases)."]]}
```

## From source {#source}

Go 1.21 or newer:

```bash
go install github.com/mmdemirbas/logmerge/cmd/logmerge@latest
logmerge --version
```

## First run {#first-run}

```oku-step-flow
{"steps":[{"t":"Point it at a directory","b":"`logmerge /var/log/myapp` walks the directory, opens archives in place and writes the merged stream to stdout."},{"t":"Write to a file","b":"`logmerge /var/log/myapp -o merged.log` — the same, into a file."},{"t":"Make it readable","b":"`logmerge -t -b /var/log/myapp | less` normalises every timestamp to one width and marks each switch between files with a `--- name ---` header."},{"t":"Check what would be merged","b":"`logmerge --dry-run /var/log/myapp` lists the matched files and exits."}]}
```
