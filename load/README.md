# Load tests

`load/run.sh` starts a disposable stack (PostgreSQL, Kafka, Redis, Debezium and the application), seeds test data,
drives mixed traffic with [k6](https://k6.io) at increasing rates and checks that nothing was oversold. It needs Docker,
Java 25, Maven and a free port 8080. It removes the stack and its data when it ends.

```bash
load/run.sh                        # 50, 100, 200 and 400 reservations per second, 30 s each
load/run.sh 400                    # one rate
DB_POOL_SIZE=50 DURATION=2m load/run.sh 100 200 400
```

Each reservation comes with five availability reads, and one reservation in ten is for the same scarce article. Payments,
cancellations and shipments are not simulated.

## First results

Measured on one 16-core developer machine that ran the load generator, the application and every dependency, with
30-second steps. They show behaviour, not production capacity.

- Up to 100 reservations/s: reservation p99 of 9 to 13 ms, availability p99 of 1 ms (target: p95 under 30 ms).
  One early run had a single stall at this rate.
- 200 reservations/s: usually p99 under 20 ms; one of the ramps failed here.
- 400 reservations/s with the default pool of 20: **collapses intermittently** (3 of 5 runs). Practically every reservation fails after
  waiting 2 s for a connection, while availability reads keep working and PostgreSQL is mostly idle.
- 400 reservations/s with a pool of 50: no failure in two runs, p99 of 17 to 18 ms. Too few runs to call it fixed.
- No oversold position and no reservation mismatch in any run.

## Congestion collapse: limited, not solved

A reservation takes a database connection three times (idempotency check, sourcing, allocation), each time waiting up
to 2 s. Once a queue forms, requests spend database work and then fail at a later step, so the queue does not drain.

Since then, at most `oms.web.reservations.max-concurrent` (16) reservations are created at once per instance. An excess
request waits up to 200 ms and then gets 503 with `Retry-After`; the script counts these as `rejected`. The figures
above were measured without this limit. With it, over three ramps of 200, 400 and 800 reservations/s:

| Rate | Result |
|---|---|
| 200 | No rejection in two runs; 10 % rejected in one, after a stall. |
| 400 | No total collapse: 0 %, 2 % and 26 % rejected. |
| 800 | **Still fails**: almost everything is rejected and pool timeouts come back. |

The explanation above is therefore incomplete: with fewer reservations in flight than pool connections, none should time
out. What holds or slows the connections is not known.
