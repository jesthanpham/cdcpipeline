# Progress

**On step:** 2 (naive consumer and reconcile)

Checkpoints: Jesthan chose to run past them overnight on 2026-12-31. Still stop if part of the spec looks wrong, or if the fixed version makes duplicates.

## Done
- Step 1: compose stack, load script, changes visible in Redpanda.
- Checked PyIceberg 0.12.0: one transaction can hold a schema change, the data and the Redpanda position.

## Next
- Naive consumer, Spark reconcile, clean match on a run with no kills.

## Asked for along the way
- Applying the same schema change twice must be harmless, because after a kill the consumer sees it again.
