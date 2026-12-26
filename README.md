# StepSafe

A Java engine for long jobs. It saves the result of every step, so a job that crashes continues from the last saved step instead of starting again.

## Status

Phase 0: one process, with results saved in a JSON file. PostgreSQL, several workers and crash takeover come next.

## Try it

You need Java 21 and Maven.

```
mvn compile exec:java "-Dexec.args=summarize"
mvn compile exec:java
```

The first command stops the program after step 2. The second runs only step 3. Delete `run.json` to start again.

## Known limit

A step runs again if the program dies after the step's work but before its result is saved.
