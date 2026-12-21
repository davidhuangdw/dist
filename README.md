# dist

Distributed algorithms in Go 1.27, composed on a per-node `node.Reactor` and tested with a deterministic simulator.

## Packages

| Package | Status | Summary |
| --- | --- | --- |
| `node/` | Ready | `Node`, `Recoverable`, `Message`, `Reactor` (`Use`, `Unuse`, `On`, `Emit`, `Flush`) |
| `sim/` | Ready | `Network`, `Cluster` (delay, drop, partition, crash/recover) |
| `link/` | Ready | `FairLossLink`, `StubbornLink`, `PerfectLink` |
| `failuredetector/` | Ready | `PerfectFD` |
| `broadcast/` | Ready | `Broadcaster`, `BEBNode` |
| `leaderelection/` | Planned | Leader election |
| `register/` | Planned | Shared registers |
| `consensus/` | Planned | Consensus |

## Algorithms

| Algorithm | Model | Uses | Emits |
| --- | --- | --- | --- |
| `FairLossLink` | crash-stop | `node.NetDeliver` | `FLDeliver`, `node.NetSend` |
| `StubbornLink` | crash-stop | `FairLossLink` | `SLDeliver` |
| `PerfectLink` | crash-stop | `StubbornLink` | `PLDeliver` |
| `PerfectFD` | crash-stop | `PerfectLink` | `Suspect` |
| `BEBNode` | crash-stop | `PerfectLink` | `BEBMessage` |

## Architecture (`node.Reactor`)

One `node.Reactor` per node; modules on the same node share it via `Use`/`Unuse` (ref-counted, scoped `On` handlers) and communicate with typed events (`On`/`Emit`).

```mermaid
flowchart LR
    Net["sim.Network"] -->|"Step(msg)"| R["node.Reactor"]
    R -->|"NetDeliver"| FL["FairLossLink"]
    FL -->|"FLDeliver"| SL["StubbornLink (ACK/Retry)"]
    SL -->|"SLDeliver"| PL["PerfectLink (Dedup)"]
    PL -->|"PLDeliver"| FD["PerfectFD"]
    PL -->|"PLDeliver"| BEB["BEBNode"]
    FD -->|"Suspect"| Upper["LeaderElection / ..."]
    BEB -->|"BEBMessage"| App["Upper Layer"]

    App -.->|"Broadcast"| BEB
    FD -.->|"Send"| PL
    BEB -.->|"Send"| PL
    PL -.->|"Send"| SL
    SL -.->|"Send"| FL
    FL -.->|"NetSend"| R
    R -.->|"[]Message"| Net
```

## Run Tests

```bash
go test -race -v ./...
```
