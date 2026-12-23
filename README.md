# dist

Distributed algorithms in Go 1.27, composed on a per-node `node.Reactor` and tested with a deterministic simulator.

## Packages

| Package | Status | Summary |
| --- | --- | --- |
| `node/` | Ready | `Node`, `Recoverable`, `Message{From, To, Payload}`, `Registry` (`Use`, `Unuse`), `Reactor` (`On`, `Emit`, `Flush`) |
| `sim/` | Ready | `Network`, `Cluster` (delay, drop, partition, crash/recover) |
| `utils/` | Ready | Shared helpers |
| `link/` | Ready | `FairLossLink`, `StubbornLink`, `PerfectLink` |
| `failuredetector/` | Ready | `PerfectFD`, `EventualPerfectFD` |
| `leaderelection/` | Ready | `MonarchicalLE`, `LowerEpochLE` |
| `broadcast/` | Ready | `Broadcaster`, `BestEffortBr` |
| `register/` | Planned | Shared registers |
| `consensus/` | Planned | Consensus |

## Algorithms

| Algorithm | Model | Uses | Emits |
| --- | --- | --- | --- |
| `FairLossLink` | crash-stop | `node.NetDeliver` | `FLDeliver`, `node.NetSend` |
| `StubbornLink` | crash-stop | `FairLossLink` | `SLDeliver`, `StubbornAck` |
| `PerfectLink` | crash-stop | `StubbornLink` | `PLDeliver` |
| `PerfectFD` | crash-stop | `PerfectLink` | `Suspect` |
| `EventualPerfectFD` | crash-stop (partial sync) | `PerfectLink` | `Suspect`, `Restore` |
| `MonarchicalLE` | crash-stop (partial sync) | `EventualPerfectFD` | `Trust` |
| `LowerEpochLE` | crash-recovery (partial sync) | `FairLossLink` | `Trust` |
| `BestEffortBr` | crash-stop | `PerfectLink` | `BEBDeliver` |

## Architecture (`node.Reactor` + `node.Registry`)

One `node.Reactor` per node (embedding `node.Registry` for ref-counted `Use`/`Unuse`). Modules communicate via typed `On`/`Emit` events; all `*Deliver` events are `{From, Payload}`.

```mermaid
flowchart LR
    Net["sim.Network"] -->|"Step(msg)"| R["node.Reactor"]
    Reg["node.Registry (Use/Unuse)"] --- R

    R -->|"NetDeliver"| FL["FairLossLink"]
    FL -->|"FLDeliver"| SL["StubbornLink (ACK/Retry)"]
    FL -->|"FLDeliver"| LE2["LowerEpochLE"]
    SL -->|"SLDeliver"| PL["PerfectLink (Dedup)"]
    PL -->|"PLDeliver"| FD["PerfectFD / EventualPerfectFD"]
    PL -->|"PLDeliver"| BEB["BestEffortBr"]
    FD -->|"Suspect / Restore"| LE["MonarchicalLE"]
    LE -->|"Trust"| Upper["Consensus / ..."]
    LE2 -->|"Trust"| Upper
    BEB -->|"BEBDeliver"| App["Upper Layer"]

    App -.->|"Broadcast"| BEB
    FD -.->|"Send"| PL
    BEB -.->|"Send"| PL
    PL -.->|"Send"| SL
    SL -.->|"Send"| FL
    LE2 -.->|"Send"| FL
    FL -.->|"NetSend"| R
    R -.->|"[]Message"| Net
```

## Run Tests

```bash
go test -race -v ./...
```
