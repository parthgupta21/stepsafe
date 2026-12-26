# Draft: the bug that only appeared after killing 113 workers

*Draft for Hashnode. Rewrite it in your own words before publishing.*

StepSafe is a Java engine that saves every step of a long job, so another server can continue it after a crash. The unit tests passed. The integration tests killed real processes, and they passed too.

Then I ran it for 30 minutes under load while a script killed workers, froze them, stopped Kafka and crashed PostgreSQL. It checked 8,370 runs and 83,700 steps. No run was lost and every saved result was correct. One number was wrong: a single step had sent its "completed" event twice.

## What happened

I could not replay that exact crash, but a test that loses the reply on purpose gives the same double event.

Saving a step is one transaction: check that this worker still owns the run, write the result, and add an event. If the database connection breaks, the worker tries again for up to 20 seconds.

The hidden case is a crash **after** PostgreSQL commits but **before** its reply arrives:

1. The worker sends `COMMIT`.
2. PostgreSQL saves everything, then crashes.
3. The worker sees a broken connection. It cannot tell whether the save worked.
4. It tries again. It still owns the run, so the ownership check passes.
5. The result is written over itself, which is harmless. A second event is added, which is not.

The two events had different IDs, so a consumer that ignores repeated IDs would still count the step twice.

## The fix

The second try has to notice that the first one worked. The write now skips a step that is already completed, and the event is added only when the write changed something:

```sql
INSERT INTO workflow_step (...) VALUES (...)
ON CONFLICT (run_id, position) DO UPDATE SET ...
WHERE workflow_step.status <> 'COMPLETED'
```

After the fix, the same 30-minute test ran 8,714 runs with 135 kills and found no doubles.

## What I learned

- **A failed commit is not the same as a rolled-back commit.** After a lost reply, the only safe assumption is "unknown", so a retried write must be safe to repeat.
- **Test the whole system, then count.** The test does not check that recovery "looks fine". It compares every run with its expected steps and events.
- **Rare bugs need volume.** This one appeared once in 83,700 steps.
