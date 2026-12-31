# emanet

A durable job queue platform in Go, built from scratch to learn how its parts
work. *Emanet* is Turkish for something entrusted to your care: a job the
system has accepted must not be lost.

> **Status:** the key-value store of phase 1 works. The message broker is in progress.
> This is a learning project, not intended for production use.

## Planned architecture

```
client -> load balancer -> API node 1..N (custom HTTP server)
                                | TCP
                       storage node: broker + KV
                            (shared WAL package)
                                | TCP
                       workers (worker pool)
```

Delivery is at-least-once, so jobs must be idempotent.

## Run the key-value store

```sh
go run ./cmd/emanet-storage -data ./data
redis-cli -p 7379 SET greeting hello
```

It supports `PING`, `GET`, `SET key value`, and `DEL key`, without options.
`SET` and `DEL` reply after the change has been synced to disk. Changes that
arrive at the same time share a sync. With
`-sync-interval 1s`, they reply earlier and the log is synced within a second,
so a power loss can remove recent changes. See the
[benchmarks](docs/benchmarks.md).

All data must fit in memory. From time to time the store writes a snapshot of it
and deletes the part of the log that the snapshot covers.

## Phases

1. WAL and key-value store ([#1](https://github.com/kefyusuf/emanet/issues/1))
2. Message broker: leases, ack, redelivery, dead letters ([#26](https://github.com/kefyusuf/emanet/issues/26))
3. Worker pool
4. HTTP server
5. Load balancer: health checks, connection draining

## References

- HTTP: RFC 9110 and RFC 9112. The supported subset will be documented here.
- API errors: RFC 9457 (Problem Details)
- Key-value protocol: a subset of the Redis serialization protocol (RESP)
- Security: OWASP API Security Top 10 (2023) and relevant OWASP ASVS requirements

## Security

Phase 1 has no authentication or TLS. Do not expose it to an untrusted network.
