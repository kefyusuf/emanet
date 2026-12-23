# emanet

The owner writes the implementation to learn from it. Unless asked to
implement something, help with tests, reviews, and explanations.

## Checks

CI runs these on Linux, the target platform:

```sh
gofmt -l .
go vet ./...
go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...
go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
go test -race ./...
```

Run durability and crash tests on Linux (WSL2 or Docker). Directory `fsync`
does not work the same way on Windows.

## Constraints

- Do not build the HTTP server or load balancer on `net/http`. It may be used
  as a client in tests.
- Use the Go standard library for TLS and cryptography.
- Clients select from registered job types. Never execute client-supplied
  commands.
