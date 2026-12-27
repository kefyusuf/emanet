# Benchmarks

These numbers compare settings on one machine. They do not predict the speed on
other hardware.

## Environment

- Date: 2026-12-27
- CPU: AMD Ryzen 5 7500F, 6 cores, 12 threads
- System: Docker Desktop on Windows 11, WSL2 kernel 6.18.33.2, Go 1.27.5
- File system: overlay inside the WSL2 virtual machine. An `fsync` goes through
  the virtual disk, so it is slower than on the hardware itself.
- About 14 to 17 other containers were running. The disk sometimes stalled, so
  the slowest runs say more about the machine than about the store.

## SET over TCP

The server and the clients run in one process and talk over loopback. Each
client waits for a reply before it sends the next command. Values are 100 bytes,
and each client writes 1000 different keys.

"Before" is commit `c298fe3`, in which each change waited for its own `fsync`.
"After" has group commit: changes that arrive during an `fsync` share the next
one. Both versions ran in turns, seven times each. The table shows the median,
with the lowest and highest result in parentheses. This is one turn:

```sh
go test -run xxx -bench Set -benchtime 2s ./internal/kvserver
```

By default, every change is synced before the reply:

| Clients | Version | SET/s | p50 (ms) | p99 (ms) |
| ---: | --- | ---: | ---: | ---: |
| 1 | before | 230 (130–250) | 4.2 (3.9–7.5) | 8.0 (4.9–20) |
| 1 | after | 230 (24–247) | 4.1 (3.9–38) | 6.9 (5.1–189) |
| 8 | before | 221 (37–243) | 34 (33–186) | 72 (37–1,118) |
| 8 | after | 946 (49–982) | 8.3 (8.0–138) | 12 (10–359) |
| 64 | before | 224 (48–253) | 276 (253–1,441) | 343 (273–1,695) |
| 64 | after | 6,758 (789–7,461) | 9.0 (8.4–66) | 15 (11–160) |

With `-sync-interval 1s`:

| Clients | Version | SET/s | p50 (ms) | p99 (ms) |
| ---: | --- | ---: | ---: | ---: |
| 1 | before | 39,504 (23,501–45,117) | 0.017 (0.016–0.020) | 0.081 (0.066–0.10) |
| 1 | after | 38,312 (26,569–42,925) | 0.020 (0.017–0.022) | 0.079 (0.071–0.14) |
| 8 | before | 45,120 (26,568–48,903) | 0.10 (0.10–0.11) | 0.95 (0.91–1.2) |
| 8 | after | 36,405 (27,304–40,254) | 0.13 (0.13–0.14) | 1.2 (1.0–3.0) |
| 64 | before | 82,905 (17,347–90,189) | 0.24 (0.21–0.36) | 6.9 (5.6–53) |
| 64 | after | 77,540 (47,566–108,560) | 0.42 (0.40–0.49) | 7.4 (5.2–16) |

- By default, throughput now grows with the number of clients: 4 times as much
  with 8 clients, and 30 times with 64. A single client has nothing to share.
- A client often waits for two syncs: the running one, and then its own.
- One sync covers at most 2048 changes or about 1 MiB, so large values share
  less.
- With an interval, there is usually no sync to share, and the queue adds some
  work. The median throughput fell by 19% with 8 clients and by 6% with 64.
- With an interval of 1s, the log still syncs much more often than once a second
  at this load, because it allows at most 2048 unsynced records.

## Pause at the start of a snapshot

Writes wait while the map is copied. The values are not copied, so their size
does not matter.

```sh
go test -run xxx -bench Copy -benchtime 2s -count 3 ./internal/kv
```

| Keys | Pause (ms) |
| ---: | ---: |
| 10,000 | 0.28–0.40 |
| 100,000 | 3.3–4.7 |
| 1,000,000 | 76–742 |
