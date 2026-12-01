#### sqlitelb, small payload: readings/s (median), p50 / p99 append latency ms

| batch | JSON (baseline, before change) | JSON (after change, control) | binary (after change) | old stream (reference) | binary vs JSON (after) |
|---:|---:|---:|---:|---:|---:|
| 1 | 3,445 (0.24 / 0.89) | 3,464 (0.25 / 0.97) | 3,507 (0.24 / 1.29) | HANG (3/3) | +1% |
| 10 | 18,978 (0.47 / 1.65) | 19,825 (0.44 / 1.66) | 19,474 (0.43 / 1.78) | 20,185 (0.41 / 1.84) (1/3 OK) | -2% |
| 100 | 66,895 (1.35 / 5.09) | 65,458 (1.36 / 4.55) | 70,128 (1.31 / 4.32) | 69,741 (1.28 / 5.26) (2/3 OK) | +7% |
| 1000 | 109,418 (8.04 / 19.99) | 108,381 (8.33 / 17.34) | 126,604 (7.10 / 15.30) | 97,625 (7.40 / 54.69) | +17% |
| 10000 | 116,394 (84.45 / 104.50) | 118,829 (82.45 / 108.99) | 139,027 (72.40 / 91.84) | – | +17% |

#### sqlitelb, large payload: readings/s (median), p50 / p99 append latency ms

| batch | JSON (baseline, before change) | JSON (after change, control) | binary (after change) | binary vs JSON (after) |
|---:|---:|---:|---:|---:|
| 1 | 2,431 (0.36 / 1.78) | 2,234 (0.36 / 2.14) | 2,103 (0.40 / 1.72) | -6% |
| 10 | 5,242 (1.71 / 7.14) | 5,168 (1.76 / 7.15) | 5,314 (1.69 / 7.08) | +3% |
| 100 | 7,659 (11.68 / 21.97) | 7,591 (11.86 / 21.28) | 8,395 (10.65 / 19.80) | +11% |
| 1000 | 7,739 (126.51 / 170.38) | 8,112 (122.96 / 131.08) | 8,606 (116.62 / 129.99) | +6% |
| 10000 | 7,270 (1,374 / 1,434) | 6,887 (1,433 / 1,522) | 7,353 (1,355 / 1,418) | +7% |

#### sqlite, small payload: readings/s (median), p50 / p99 append latency ms

| batch | JSON (baseline, before change) | JSON (after change, control) | binary (after change) | old stream (reference) | binary vs JSON (after) |
|---:|---:|---:|---:|---:|---:|
| 1 | 5,240 (0.13 / 1.15) | 6,423 (0.13 / 0.48) | 6,152 (0.13 / 0.52) | HANG (3/3) | -4% |
| 10 | 34,878 (0.23 / 0.82) | 33,143 (0.25 / 0.95) | 30,596 (0.25 / 1.32) | HANG (3/3) | -8% |
| 100 | 67,623 (1.32 / 4.56) | 70,733 (1.30 / 4.14) | 80,862 (1.14 / 3.88) | HANG (3/3) | +14% |
| 1000 | 100,288 (9.25 / 18.25) | 100,412 (9.42 / 15.50) | 114,537 (8.13 / 15.72) | HANG (3/3) | +14% |
| 10000 | 108,978 (90.19 / 115.04) | 109,960 (90.59 / 108.71) | 122,049 (81.36 / 97.26) | – | +11% |

#### sqlite, large payload: readings/s (median), p50 / p99 append latency ms

| batch | JSON (baseline, before change) | JSON (after change, control) | binary (after change) | binary vs JSON (after) |
|---:|---:|---:|---:|---:|
| 1 | 3,397 (0.23 / 1.67) | 3,322 (0.24 / 0.80) | 3,109 (0.26 / 0.81) | -6% |
| 10 | 6,056 (1.50 / 5.96) | 5,450 (1.64 / 7.01) | 5,673 (1.56 / 6.63) | +4% |
| 100 | 8,255 (11.18 / 17.32) | 7,564 (11.88 / 22.08) | 8,214 (10.85 / 20.56) | +9% |
| 1000 | 5,947 (155.97 / 246.43) | 7,944 (124.14 / 148.72) | 8,248 (119.87 / 154.74) | +4% |
| 10000 | 7,281 (1,361 / 1,567) | 7,508 (1,317 / 1,426) | 7,873 (1,249 / 1,349) | +5% |

#### Where the time goes (µs per reading, medians; batch 1000)

| plugin | payload | path | wall | client encode | HTTP + wire + client other | server decode | server re-encode | plugin (parse + insert) | of which JSON parse (offline est.) | server other | server CPU | client CPU | body B/reading |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sqlitelb | small | JSON (baseline, before change) | 9.1 | 2.0 | 0.6 | 0.0 | 0.0 | 6.2 | 0.5 | 0.3 | 5.2 | 2.3 | 227 |
| sqlitelb | small | JSON (after change, control) | 9.2 | 2.1 | 0.6 | 0.0 | 0.0 | 6.2 | 0.5 | 0.3 | 5.4 | 2.3 | 227 |
| sqlitelb | small | binary (after change) | 7.9 | 0.1 | 0.7 | 0.3 | 0.6 | 5.9 | 0.4 | 0.3 | 6.2 | 0.5 | 162 |
| sqlitelb | large | JSON (baseline, before change) | 129.2 | 47.3 | 9.9 | 0.0 | 0.0 | 62.8 | 11.2 | 9.2 | 64.8 | 55.7 | 8,202 |
| sqlitelb | large | JSON (after change, control) | 123.3 | 45.0 | 7.8 | 0.0 | 0.0 | 61.8 | 11.3 | 8.7 | 63.0 | 51.1 | 8,202 |
| sqlitelb | large | binary (after change) | 116.2 | 3.1 | 13.9 | 10.5 | 18.2 | 59.2 | 12.6 | 11.3 | 91.9 | 15.4 | 8,115 |
| sqlite | small | JSON (baseline, before change) | 10.0 | 2.0 | 0.7 | 0.0 | 0.0 | 7.0 | 0.4 | 0.3 | 6.7 | 2.3 | 227 |
| sqlite | small | JSON (after change, control) | 10.0 | 2.1 | 0.7 | 0.0 | 0.0 | 6.9 | 0.4 | 0.3 | 6.7 | 2.4 | 227 |
| sqlite | small | binary (after change) | 8.7 | 0.1 | 0.7 | 0.3 | 0.6 | 6.8 | 0.4 | 0.3 | 7.5 | 0.5 | 162 |
| sqlite | large | JSON (baseline, before change) | 168.1 | 51.0 | 21.6 | 0.0 | 0.0 | 83.4 | 11.7 | 12.2 | 78.7 | 71.2 | 8,202 |
| sqlite | large | JSON (after change, control) | 125.9 | 47.2 | 8.1 | 0.0 | 0.0 | 61.1 | 11.7 | 9.6 | 63.4 | 55.2 | 8,202 |
| sqlite | large | binary (after change) | 121.2 | 3.4 | 15.4 | 10.8 | 19.1 | 60.3 | 11.8 | 12.3 | 94.1 | 17.1 | 8,115 |

#### 5-minute sustained runs (sqlitelb, batch 1000, max rate, one client thread)

Closed-loop, 300 s measured after a short warmup. Interval rows every 5 s in `sustain-sqlitelb-intervals.csv`. All four runs status OK, rows verified.

| path | payload | readings/s | p50 ms | p99 ms | interval min–max readings/s | readings in 300 s | body B/reading |
|---|---|---:|---:|---:|---:|---:|---:|
| JSON | small | 105,450 | 8.62 | 17.14 | 99,123 – 110,586 | 31,635,000 | 227 |
| binary | small | 117,799 | 7.69 | 16.11 | 109,683 – 124,372 | 35,340,000 | 162 |
| JSON | large | 7,789 | 126.95 | 154.70 | 7,236 – 8,213 | 2,337,000 | 8,202 |
| binary | large | 8,523 | 115.98 | 146.05 | 7,988 – 9,050 | 2,558,000 | 8,115 |

Binary vs JSON over the 5-minute runs: small +11.7%, large +9.4%. Rates stayed in a fairly tight band (no collapse).

