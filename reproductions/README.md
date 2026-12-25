# Reproductions

**Nothing has been reproduced yet.** The six reproduction cases of P3-F06 fail in `./check` until it has.

The seventh case passes. On 25 December 2026, 20 healthy runs in CI gave no false alarm. Each one made a new cluster with Strimzi 1.4.0 and Kafka 4.4.0, and put one partition on the same three brokers in another order. It is the same small cluster and the same operation each time, so it says nothing about larger clusters or other operations.

A reproduction is a run file that `bin/replay file` can run on a disposable cluster, with a README that names the public report. It counts only if the invariant breaks in the run, and holds in the same run without the operation or the fault.

The candidates are in `design/reproduction-candidates.md`. That file also says what each one still needs.
