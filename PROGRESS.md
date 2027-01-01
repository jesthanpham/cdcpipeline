# Progress

**On step:** audit fixes done. Waiting for Jesthan to see the results before anything is pushed.

## Done
- Steps 1 to 7: the pipeline, the kill tests, the benchmark and the README. See NOTES.md.
- Stricter Spark check, tested with 10 planted faults.
- The consumer skips changes Debezium sends again. 3 Debezium kills, 12,008 resent changes skipped, all matched.
- Manifests are merged while writing.
- Cleanup job that keeps the saved position.
- Spark jobs try again when the consumer commits first. Found when compaction crashed during the live test.
- All tests run again: 20 naive kills gave 3,275 duplicate rows, 80 exactly-once kills gave 0 duplicates and 0 missing.
- 60-minute benchmark again: 1,328 files to 2, p95 64.3 ms to 24.0 ms (63% lower, was 82% before manifests were merged).

## Left out on purpose
- `numeric` columns, one commit across both tables, recovery from a new Debezium snapshot, GitHub Actions.
