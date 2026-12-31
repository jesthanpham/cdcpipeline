# Progress

**On step:** all 7 steps done. Waiting for Jesthan to review.

Checkpoints: Jesthan chose to run past them overnight on 2026-12-31. Each step's "Try it yourself" is in NOTES.md.

## Done
- Step 1: compose stack, load script, changes visible in Redpanda.
- Step 2: naive consumer, Spark check matches with no kills, and the check catches planted damage.
- Step 3: naive consumer killed 20 times, 2,961 duplicate rows.
- Step 4: position stored in the Iceberg commit. 80 kills, 0 duplicates, 0 missing.
- Step 5: column added and column widened while running. Applying the same schema change twice is harmless.
- Step 6: 60-minute run. 1,344 files to 2, p95 163.7 ms to 28.3 ms.
- Step 7: README.

## Next
- Nothing planned. Known gaps are listed in the README under "What this doesn't prove".
