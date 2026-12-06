# Test results

Measured on a MacBook Air (Apple Silicon), PostgreSQL 16, 500,000 transactions per
batch loaded in 10 chunks of 50,000. Re-run any time with:

```bash
python tests/failure_scenarios.py     # 20 failure scenarios
python tests/measure_recovery.py      # recovery-time benchmark (~12 min)
```

## 1. Failure scenarios: 20 / 20 passed

**Golden rule checked after every scenario:** the report table that Power BI reads
(`core.fact_transactions`) holds either the complete, correct batch (498,500 rows,
amount matching a clean run to the cent) or nothing at all. It never holds partial,
duplicated or wrong data. For every BLOCK scenario the test also tries to force a
publish and confirms it is refused.

| # | Scenario | Expected | Outcome | Result |
|---|---|---|---|---|
| 1 | Crash while writing chunk 1 | Recover | Resumed, published | ✅ |
| 2 | Crash while writing chunk 3 | Recover | Resumed from chunk 3, published | ✅ |
| 3 | Crash while writing chunk 5 | Recover | Resumed from chunk 5, published | ✅ |
| 4 | Crash while writing chunk 8 | Recover | Resumed from chunk 8, published | ✅ |
| 5 | Crash while writing chunk 10 | Recover | Resumed from chunk 10, published | ✅ |
| 6 | Process killed instantly (`kill -9`) mid-load | Recover | Resumed, published | ✅ |
| 7 | Database connection terminated mid-load | Recover | Resumed, published | ✅ |
| 8 | Two crashes in a row (chunk 3, then 7) | Recover | Resumed, published | ✅ |
| 9 | Crash after last chunk, before batch marked LOADED | Recover | Reconcile refused the unfinished batch; resume completed it | ✅ |
| 10 | Whole batch processed twice | Recover | No duplicates; totals unchanged | ✅ |
| 11 | Publish step run twice | Recover | No double counting | ✅ |
| 12 | File altered after the bank sent it | Block | Fingerprint mismatch; load refused | ✅ |
| 13 | File cut short (fingerprint updated to match) | Block | Reconciliation blocked: row count, amount, row coverage | ✅ |
| 14 | Control file reports a different total (+$100) | Block | Reconciliation blocked: amount | ✅ |
| 15 | Loaded row deleted behind the pipeline's back | Block | Reconciliation blocked | ✅ |
| 16 | Loaded row's amount changed by $0.01 | Block | Reconciliation blocked: amount | ✅ |
| 17 | Fake extra transaction inserted | Block | Reconciliation blocked | ✅ |
| 18 | Checkpoint row lost while chunk data remains | Recover | Chunk re-done cleanly, published | ✅ |
| 19 | Source sends 2% bad rows (limit 1%) | Block | Reconciliation blocked: reject rate | ✅ |
| 20 | Tonight's file never arrives | Block | Nothing loaded or published | ✅ |

### Bug found by the tests (and fixed)

The first run passed 18/20. Two of those failures were a wording bug in the test's
own pass check. The third finding was a real pipeline bug: when a duplicate
transaction with no merchant (a transfer, say) was detected **across** chunk
boundaries, the loader wrote `NaN` into a JSON column and the load crashed. Re-doing
a chunk after a lost checkpoint also couldn't succeed. **Fix:** empty values are now
stored as `""`, and each chunk write first clears that chunk's earlier rows inside the
same transaction, so re-doing a chunk is always safe (idempotent). After the fix: 20/20.

## 2. Recovery time: resume vs full reload

For each crash position, only the **recovery attempt** is timed. Median of 5 runs.

| Crash in chunk | Full reload | Resume | Time saved |
|---|---|---|---|
| 1 | 4.33 s | 4.04 s | 6.6% |
| 2 | 4.10 s | 3.67 s | 10.5% |
| 3 | 4.12 s | 3.31 s | 19.7% |
| 4 | 4.17 s | 2.94 s | 29.5% |
| 5 | 4.26 s | 2.61 s | 38.7% |
| 6 | 4.53 s | 2.25 s | 50.2% |
| 7 | 4.32 s | 1.86 s | 56.8% |
| 8 | 4.42 s | 1.49 s | 66.2% |
| 9 | 4.42 s | 1.10 s | 75.1% |
| 10 | 4.68 s | 0.73 s | 84.3% |
| **Average** | **4.33 s** | **2.40 s** | **44.6%** |

- **Load recovery time is cut by 44.6% on average** (assuming a crash is equally likely
  at any chunk), and by up to **84%** for failures late in the batch.
- Including reconciliation and publishing, which take the same 7.55 s either way, the
  end-to-end saving is 16.3%.
- 44.6% is close to the theoretical ceiling of 45%. With 10 chunks and a crash equally
  likely in any of them, resume skips 4.5 chunks on average (0 + 1 + … + 9 out of 10),
  so the average saving can't exceed 45% however large the batch.
