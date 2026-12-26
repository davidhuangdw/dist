# dist

Distributed algorithms in Go 1.27, composed on a per-node `node.Reactor` and tested with a deterministic simulator.

Based on *Introduction to Reliable and Secure Distributed Programming* by Christian Cachin, Rachid Guerraoui, and Luís Rodrigues (CGR).

## Packages

| Package | Status | Summary |
| --- | --- | --- |
| `node/` | Ready | `Node`, `Recoverable`, `Message{From, To, Payload}`, `Registry` (`Use`, `Unuse`), `Reactor` (`On`, `Emit`, `Flush`) |
| `sim/` | Ready | `Network`, `Cluster` (delay, drop, partition, crash/recover) |
| `utils/` | Ready | Shared helpers |
| `link/` | Ready | `FairLossLink`, `StubbornLink`, `PerfectLink`, `AuthLink` (`Authority`) |
| `failuredetector/` | Ready | `PerfectFD`, `EventualPerfectFD`, `ByzantineFD` |
| `leaderelection/` | Ready | `MonarchicalLE`, `LowerEpochLE`, `ByzantineLE`, `RotatingByzantineLE` |
| `broadcast/` | Ready | `Broadcaster`, `BestEffortBr`, `MajorAckBr`, `ProbBr`, `LazyProbBr`, `WaitingCausalBr` |
| `register/` | Planned | Shared registers |
| `consensus/` | Planned | Consensus |

## Algorithms

### Links (`link/`)

| Algorithm | Model | Uses | Emits | Notes |
| --- | --- | --- | --- | --- |
| `FairLossLink` | crash-stop | `node.NetDeliver` | `FLDeliver`, `node.NetSend` | Base unreliable link |
| `StubbornLink` | crash-stop | `FairLossLink` | `SLDeliver`, `StubbornAck` | Retransmit until ACK |
| `PerfectLink` | crash-stop | `StubbornLink` | `PLDeliver` | Deduplicated |
| `AuthLink` | crash-stop / Byzantine | `PerfectLink`, `Authority` | `ALDeliver` | Idealized signature oracle |

### Failure Detectors (`failuredetector/`)

| Algorithm | Model | Uses | Emits | Notes |
| --- | --- | --- | --- | --- |
| `PerfectFD` | crash-stop (sync) | `PerfectLink` | `Suspect` | Heartbeat-based $P$ |
| `EventualPerfectFD` | crash-stop (partial sync) | `PerfectLink` | `Suspect`, `Restore` | Adaptive timeout $\diamond P$ |
| `ByzantineFD` | Byzantine ($n \ge 3f+1$) | `AuthLink` | `Suspect` | Passive; $f+1$ accusations |

### Leader Election (`leaderelection/`)

| Algorithm | Model | Uses | Emits | Notes |
| --- | --- | --- | --- | --- |
| `MonarchicalLE` | crash-stop (partial sync) | `EventualPerfectFD` | `Trust` | Highest-ranked alive peer |
| `LowerEpochLE` | crash-recovery (partial sync) | `FairLossLink` | `Trust` | Lowest epoch, periodic heartbeat |
| `ByzantineLE` | Byzantine ($n \ge 3f+1$) | `AuthLink` | `Trust` | Passive; permanent blacklist ($f+1$) |
| `RotatingByzantineLE` | Byzantine ($n \ge 3f+1$) | `AuthLink` | `Trust` | Passive; $O(N)$ `highest`, $>f$ amplify / $>2f$ advance |

### Broadcast (`broadcast/`)

| Algorithm | Model | Uses | Emits | Notes |
| --- | --- | --- | --- | --- |
| `BestEffortBr` | crash-stop | `PerfectLink` | `BEBDeliver` | Typed payload envelope |
| `MajorAckBr` | crash-stop (async, $f < N/2$) | `BestEffortBr` | `URBDeliver` | Majority-ack URB, single 3-state `acks` map |
| `ProbBr` | crash-stop (unreliable) | `FairLossLink` | `PBDeliver` | Eager gossip with `round` TTL |
| `LazyProbBr` | crash-stop (unreliable + pull) | `ProbBr`, `PerfectLink` | `LPBDeliver` | Per-sender FIFO, pull repair & `gapTimeout` skip |
| `WaitingCausalBr` | crash-stop (async, $f < N/2$) | `MajorAckBr` | `CRBDeliver` | Vector clock causal order (CGR Alg. 3.15) |

## Architecture (`node.Reactor` + `node.Registry`)

One `node.Reactor` per node (embedding `node.Registry` for ref-counted `Use`/`Unuse`). Modules communicate via typed `On`/`Emit` events; all `*Deliver` events are `{From, Payload}`.

```mermaid
flowchart LR
    Net["sim.Network"] -->|"Step(msg)"| R["node.Reactor"]
    Reg["node.Registry (Use/Unuse)"] --- R

    R -->|"NetDeliver"| FL["FairLossLink"]
    FL -->|"FLDeliver"| SL["StubbornLink (ACK/Retry)"]
    FL -->|"FLDeliver"| LE2["LowerEpochLE"]
    FL -->|"FLDeliver"| PB["ProbBr (Gossip/TTL)"]
    SL -->|"SLDeliver"| PL["PerfectLink (Dedup)"]
    PL -->|"PLDeliver"| FD["PerfectFD / EventualPerfectFD"]
    PL -->|"PLDeliver"| BEB["BestEffortBr"]
    PL -->|"PLDeliver"| LPB["LazyProbBr (Pull/Timeout)"]
    PL -->|"PLDeliver"| AL["AuthLink (Authority)"]
    PB -->|"PBDeliver"| LPB
    BEB -->|"BEBDeliver"| URB["MajorAckBr (URB)"]
    URB -->|"URBDeliver"| CRB["WaitingCausalBr"]
    AL -->|"ALDeliver"| BFD["ByzantineFD"]
    AL -->|"ALDeliver"| BLE["ByzantineLE / RotatingByzantineLE"]
    FD -->|"Suspect / Restore"| LE["MonarchicalLE"]
    LE -->|"Trust"| Upper["Consensus / ..."]
    LE2 -->|"Trust"| Upper
    BLE -->|"Trust"| Upper
    CRB -->|"CRBDeliver"| App["Upper Layer"]
    LPB -->|"LPBDeliver"| App

    App -.->|"Broadcast"| CRB
    CRB -.->|"Broadcast"| URB
    URB -.->|"Broadcast"| BEB
    LPB -.->|"Broadcast"| PB
    LPB -.->|"Pull"| PL
    PB -.->|"Send"| FL
    FD -.->|"Send"| PL
    BEB -.->|"Send"| PL
    BFD -.->|"Send"| AL
    BLE -.->|"Send"| AL
    AL -.->|"Send"| PL
    PL -.->|"Send"| SL
    SL -.->|"Send"| FL
    LE2 -.->|"Send"| FL
    FL -.->|"NetSend"| R
    R -.->|"[]Message"| Net
```

## Run Tests

```bash
go test -race -v -count=1 ./...
```
