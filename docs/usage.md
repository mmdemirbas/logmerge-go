---
title: Usage
order: 20
summary: Selecting files, shaping the output, every flag, the YAML file, and the archive formats read in place.
---

> [!TLDR]
> Input paths are positional; `-e` excludes with gitignore-style globs; `-t`, `-s`, `--write-level`, `-a` and `-b` shape each line; `--config` loads a YAML base that flags override.

## Selecting files {#select}

```bash
logmerge /var/log/myapp                              # a directory
logmerge -o merged.log /var/log/app1 /var/log/app2   # several paths, into a file
logmerge -i /var/log/app1 -i /var/log/app2           # the same with -i/--in

logmerge -e "*.bak" -e "*temp*" /var/log/myapp       # gitignore-style excludes
logmerge --ignore-file .logmergeignore /var/log/myapp
logmerge --ignore-archives /var/log/myapp            # skip .zip .gz .tar … entirely
logmerge --follow-symlinks /var/log/myapp
logmerge --dry-run /var/log/myapp                    # list what would be merged
```

## Shaping the output {#shape}

```bash
logmerge -t -b /var/log/myapp                        # normalised timestamps + file headers
logmerge -a --alias "console.log=driver" --alias "*/worker/*.log=worker" /var/log/myapp
logmerge -t -s /var/log/myapp                        # replace the original timestamp
logmerge --write-level /var/log/myapp                # TRACE/DEBUG/INFO/WARN/ERROR/FATAL column
logmerge -t -s --write-level --strip-level /var/log/myapp
logmerge --since 2025-01-17T13:00:00Z --until 2025-01-17T14:00:00Z /var/log/myapp
```

## Flags {#flags}

```oku-table
{"headers":["Flag","Effect"],"rows":[["`-i, --in <path>`","Input file or directory; repeatable, added to positional args"],["`-o, --out <path>`","Output file (default: stdout)"],["`-t, --write-timestamp`","Prepend a normalised timestamp to each line"],["`-s, --strip-timestamp`","Remove the original timestamp from each line"],["`--write-level`","Prepend a normalised level column (`TRACE` … `FATAL`)"],["`--strip-level`","Remove the original level token"],["`-b, --write-block-alias`","Insert `--- name ---` when the source file changes"],["`-a, --write-line-alias`","Prepend the source alias to each line"],["`--alias <glob=name>`","Name a file or glob; repeatable"],["`-e, --exclude <pattern>`","Gitignore-style exclude; repeatable; `!` negates"],["`--ignore-file <path>`","Read exclude patterns from a file"],["`--ignore-archives`","Skip `.zip .gz .tar .rar .7z .tgz .bz2 .tbz2 .xz .txz`"],["`--since` / `--until <ts>`","Keep only lines inside the window (RFC 3339)"],["`--dry-run`","List matched files without merging"],["`--follow-symlinks`","Follow symbolic links while walking directories"],["`--config <path>`","YAML file as the base; flags override it"],["`-v, --version`","Print the version"]]}
```

## YAML configuration {#yaml}

For a setup you run often. [`conf/example.yaml`](#f/conf/example.yaml) in the repository lists every field; flags on the command line override what the file sets.

```yaml
InputPaths:
  - /var/log/myapp
  - /var/log/myapp-worker
OutputFile: /tmp/merged.log
ListFilesConfig:
  IgnoreArchives: true
  IgnorePatterns:
    - "*temp*"
    - "*.bak"
  FileAliases:
    "console.log": "driver"
    "*/worker/*.log": "worker"
MergeConfig:
  WriteTimestampPerLine: true
  WriteAliasPerBlock: true
  MinTimestamp: "2025-01-17T00:00:00Z"
  MaxTimestamp: "2025-01-18T00:00:00Z"
```

## Archives {#archives}

Archives are read during discovery, no extraction step. An entry inside one is addressed as `path/to/archive.tar.gz!/entry/name.log`, which `--alias` and `--exclude` patterns also see.

```oku-table
{"headers":["Format","Extensions","How it is read"],"rows":[["gzip","`.gz`","streamed"],["bzip2","`.bz2`","streamed"],["xz","`.xz`","streamed"],["zip","`.zip`","each entry as its own file"],["tar","`.tar`","entries buffered in memory"],["tar + gzip","`.tar.gz`, `.tgz`","streamed, entries buffered"],["tar + bzip2","`.tar.bz2`, `.tbz2`","streamed, entries buffered"],["tar + xz","`.tar.xz`, `.txz`","streamed, entries buffered"]]}
```
