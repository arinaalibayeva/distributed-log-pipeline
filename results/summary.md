# Measurements

## A leader crashes (20 crashes of the login leader, producers at 5 lines/s each)

| | median | fastest | slowest |
|---|---|---|---|
| another broker leads (s after the kill) | 1.97 | 1.92 | 2.02 |
| a line is accepted again (s after the kill) | 2.13 | 2.05 | 2.27 |
| login lines waiting at the peak | 25 | 25 | 26 |
| search lines waiting at the peak | 15 | 15 | 15 |
| login handed back (s after the restart) | 5.525 | 5.47 | 5.66 |
| both backlogs gone (s after the restart) | 15.57 | 15.32 | 16.34 |

## Message loss between brokers

| capacity | loss | lines/s | median ms | 95th ms | 99th ms | longest gap s | leader changes |
|---|---|---|---|---|---|---|---|
| on | 0% | 23.7 | 253.3 | 258.9 | 261.5 | 0.2 | 0 over 3 runs |
| on | 10% | 23.7 | 253.4 | 259.4 | 337.6 | 0.3 | 0 over 3 runs |
| on | 30% | 23.4 | 253.6 | 379.7 | 410.3 | 0.5 | 0 over 3 runs |
| on | 50% | 21.6 | 254.5 | 466.4 | 702.6 | 0.8 | 0 over 3 runs |
| off | 0% | 968.9 | 6.1 | 6.7 | 7.3 | 0.0 | 0 over 3 runs |
| off | 10% | 969.1 | 6.0 | 6.6 | 7.1 | 0.2 | 0 over 3 runs |
| off | 30% | 634.9 | 6.0 | 7.1 | 206.5 | 0.6 | 0 over 3 runs |
| off | 50% | 149.0 | 6.5 | 212.9 | 481.1 | 1.1 | 0 over 3 runs |
