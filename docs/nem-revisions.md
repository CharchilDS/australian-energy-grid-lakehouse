# NEM monthly snapshots

The bundle builder inserts the NEM resolver before the generated Silver merge. Existing Bronze streams, checkpoints and the original Phase 4 sample notebook are unchanged.

The resolver reads the immutable file paths and modification times in the NEM landing volume. For each region, UTC settlement time and period type, it chooses the last landed observation. A newer file can extend or correct a month. An omitted key does not request deletion. Equal-time observations must agree on demand and price. The file path only breaks ties between identical measurements.

The merge stops for missing file metadata, duplicate keys within a file, unsupported region or period, conflicting latest values, or a Silver measurement missing from Bronze history. Unchanged measurements retain their existing Silver lineage.

Landing time represents arrival order. It cannot establish publisher order if an older snapshot is newly uploaded later. Preserve file modification times and the append-only history. Repeated identical bytes skipped by the landing client do not create another revision event.

Offline tests exercise the selection SQL and bundle assembly. Before enabling daily runs, verify metadata paths, Spark execution and Delta reruns on isolated test inputs. The historical job retains its fixed reconciliation dates. Do not use it as a daily refresh.
