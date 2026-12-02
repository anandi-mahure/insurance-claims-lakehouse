# Weeks 1–2 guide

How to use this repo: write code in `src/lakehouse/`, run `pytest` until it's green, then run the notebooks on Databricks. Hints are in every TODO. Try each function before asking for the answer.

How to split a 3-hour session: 45 min learn, 45 min follow an example, 60 min implement alone, 30 min exercises and notes.

Commit at least once a day. Good messages say what changed and why:

```
feat(bronze): read raw files with explicit schemas
test(silver): dedupe keeps latest record per claim
fix(silver): parse invalid dates as null instead of failing
```

---

## Week 1 (7–13 Dec): Databricks, PySpark basics, bronze

| Day | Learn | Do | Tests to turn green |
| --- | --- | --- | --- |
| Mon 7 | Databricks workspace, compute, catalogs, volumes, Git folders | Free Edition account; fork/push this repo; connect it as a Git folder; run notebook 00 | — |
| Tue 8 | Explicit schemas, `StructType`, data types | Write `POLICIES_SCHEMA`, `CLAIMS_SCHEMA`, `PAYMENTS_SCHEMA` | `test_all_schemas_defined`, `test_*_schema_columns`, `test_bronze_keeps_bad_dates_as_strings` |
| Wed 9 | `spark.read`, CSV vs JSON options, select/filter/withColumn | `read_raw`; notebook 01 parts A1–A2 | `test_read_raw_csv_uses_schema`, `test_read_raw_json` |
| Thu 10 | Transformations vs actions, lazy evaluation, `explain()`, narrow vs wide | `add_load_metadata`; parts A3–A4 | `test_add_load_metadata` |
| Fri 11 | Delta basics, transaction log, `DESCRIBE HISTORY` | `write_bronze`; part B; re-run and check counts | all of `tests/test_bronze.py` |
| Sat 12 | Review | README results table (bronze rows); push | — |
| Sun 13 | Rest or catch-up | — | — |

### Week 1 interview questions (say each aloud)

1. **What is the medallion architecture?** Bronze holds raw data as received, silver cleaned and conformed data, gold business-ready tables. Keeping bronze raw lets you reprocess from source when logic changes or a bug is found.
2. **Why define a schema instead of inferring it?** Inference costs an extra pass, can guess types wrongly and can change between runs. An explicit schema is faster and catches bad data early.
3. **Why are dates strings in bronze?** Bronze keeps data exactly as received. Parsing "31/02/2026" as a date would silently turn it into null, and the evidence of the bad value would be lost.
4. **When use Spark instead of pandas?** When data won't fit in one machine's memory or must scale across a cluster. For small data pandas is simpler and faster.
5. **Transformations vs actions?** Transformations build a plan and run nothing; actions such as `count` or `write` trigger execution. Lazy evaluation lets Spark optimise the whole plan first.
6. **Narrow vs wide transformations?** Narrow ones (filter) stay within a partition; wide ones (groupBy, join) shuffle data between executors. That's the `Exchange` in the explain plan.
7. **Delta Lake vs Parquet?** Delta adds a transaction log: ACID writes, MERGE, schema enforcement, time travel.
8. **STAR: a time you found bad data.** TCS migration: validated migrated insurance records against source, contributing to a 40% drop in post-migration defect tickets and 99.2% accuracy.

### Week 1 SQL thread
LeetCode SQL 50, problems 1–10. Explain each answer aloud.

### Week 1 done when
- [ ] `pytest tests/test_bronze.py` all green
- [ ] 4 bronze tables in Databricks with load metadata
- [ ] Re-running bronze doesn't change row counts
- [ ] Notebook 01 part A complete
- [ ] 8 questions answered without notes
- [ ] 10 SQL problems

---

## Week 2 (14–20 Dec): silver

| Day | Learn | Do | Tests to turn green |
| --- | --- | --- | --- |
| Mon 14 | String functions, `when`/`otherwise`, nulls | `clean_claim_status` | `test_clean_claim_status` |
| Tue 15 | Date parsing, ANSI mode, decimals vs floats | `parse_claim_dates`, `cast_claim_amount` | `test_parse_claim_dates`, `test_cast_claim_amount_keeps_nulls_and_negatives` |
| Wed 16 | Window functions: `row_number`, `rank`, `dense_rank`, `lag` | `dedupe_latest`; notebook 02 part A 2–4 | `test_dedupe_latest_keeps_most_recent` |
| Thu 17 | Joins: inner, left, left anti, left semi; join explosion | `find_orphan_claims`, `flag_orphans`, `build_silver_claims`; part A 1 and 5 | `test_find_orphan_claims`, `test_flag_orphans_keeps_every_row`, `test_build_silver_claims_end_to_end` |
| Fri 18 | Delta MERGE, idempotency, late-arriving data | `merge_into_silver`; notebook 02 parts B–C with the incremental file | Databricks checks in part C |
| Sat 19 | Review | README: silver rows, orphans and invalid dates found vs the manifest | — |
| Sun 20 | Rest or catch-up | — | — |

### Week 2 interview questions

1. **How do you deduplicate keeping the latest record?** `row_number()` over a window partitioned by the business key, ordered by update timestamp descending; keep row 1.
2. **row_number vs rank vs dense_rank?** On a tie, row_number still gives 1, 2; rank gives 1, 1, 3; dense_rank gives 1, 1, 2. For dedupe you need exactly one row, so row_number.
3. **What does MERGE do?** Matches incoming rows to a target on a key: updates matches, inserts new rows. It makes loads idempotent.
4. **Why must you dedupe before MERGE?** If two source rows match the same target row, MERGE fails, because it can't know which update wins.
5. **Left anti join?** Rows from the left with no match on the right, e.g. claims with no policy.
6. **Why can a left join increase row count?** If the right side has duplicate keys, each left row matches several right rows. Deduplicate or `distinct` the right side first.
7. **Why decimals for money?** Floats can't represent values like 0.10 exactly, so totals drift. Decimal keeps exact cents.
8. **What is idempotency?** Running twice gives the same result as running once, so retries and backfills are safe.
9. **How do you handle late-arriving data?** Keep event and load timestamps; MERGE on keys so late records update the right rows; reprocess affected aggregates.

### Week 2 SQL thread
LeetCode SQL 50, problems 11–20.

### Week 2 done when
- [ ] `pytest` all 14 tests green
- [ ] `silver_claims` in Databricks, 0 duplicate claim_ids
- [ ] MERGE re-run gives identical counts
- [ ] Incremental file applied: new claims added, updated statuses visible
- [ ] Orphans and invalid dates found match the manifest (explain any difference)
- [ ] README results table filled from your own run
- [ ] 9 questions answered without notes
- [ ] 20 SQL problems total
