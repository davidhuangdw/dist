# dist

A Go repository for practicing distributed algorithms. Algorithms are implemented as pure state machines and verified with a deterministic simulation engine.

## Directory Structure

- `node/` — Common node interface (`Node`), optional `Recoverable` hook, and unified message envelope (`Message`)
- `sim/` — Deterministic simulation engine (virtual network, logical clock, drop/delay/partition faults, node crash/recover) and minimal example test
- `link/` — Point-to-point links (`FairLossLink`, `StubbornLink`, `PerfectLink`, `LoggedPerfectLink`)
- `failuredetector/` — Failure detectors (to be implemented)
- `leaderelection/` — Leader election (to be implemented)
- `broadcast/` — Broadcast / Uniform Reliable Broadcast (to be implemented)
- `register/` — Distributed / Shared Registers (to be implemented)
- `consensus/` — Consensus algorithms (to be implemented)

## Running Tests

Run all tests with the race detector using Go 1.27:

```bash
go test -race -v ./...
```
