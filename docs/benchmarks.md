# Benchmarks

These numbers compare settings on one machine. They do not predict the speed on
other hardware.

## Environment

- Date: 2026-12-27
- CPU: AMD Ryzen 5 7500F, 6 cores, 12 threads
- System: Docker Desktop on Windows 11, WSL2 kernel 6.18.33.2, Go 1.27.5
- File system: overlay inside the WSL2 virtual machine. An `fsync` goes through
  the virtual disk, so it is slower than on the hardware itself.
- About 17 other containers were running, so the results vary between runs.

## SET over TCP

The server and the clients run in one process and talk over loopback. Each
client waits for a reply before it sends the next command. Values are 100 bytes,
and each client writes 1000 different keys. Every setting ran three times for
about 8 seconds or longer. The table shows the lowest and highest result.

```sh
go test -timeout 20m -run xxx -bench Set -benchtime 8s -count 3 ./internal/kvserver
```

| `-sync-interval` | Clients | SET/s | p50 (ms) | p99 (ms) | Slowest (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0 (default) | 1 | 80–162 | 4.4–8.2 | 25–53 | 45–115 |
| 0 (default) | 8 | 192–210 | 35–36 | 95–107 | 120–924 |
| 0 (default) | 64 | 53–221 | 283–312 | 353–27,048 | 357–27,354 |
| 1s | 1 | 27,782–32,100 | 0.020–0.021 | 0.11–0.16 | 18–62 |
| 1s | 8 | 41,527–48,027 | 0.064–0.072 | 1.7–2.3 | 48–114 |
| 1s | 64 | 37,341–52,330 | 0.30–0.43 | 16–35 | 190–1,410 |

- By default, each change waits for its own `fsync`, one after the other. More
  clients therefore mostly add waiting time. Group commit should improve this.
- In one run with 64 clients, writes stalled for about 27 seconds. The cause is
  unknown. The other two runs had a p99 of 353 ms and 1,112 ms.
- With an interval of 1s, the log synced much more often than once a second at
  this load, because it allows at most 2048 unsynced records. At 30,000 SET/s,
  that is about 15 syncs per second.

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
