# Ring of the Middle Earth - Architecture Document

This document outlines the architectural decisions and internal workings of the Option A (Akka) implementation for the distributed strategy game "Ring of the Middle Earth".

## 1. Actor Hierarchy and Cluster Strategy

The system is deployed as a 3-node Akka Cluster running inside Docker containers (`akka-node-1`, `akka-node-2`, `akka-node-3`).

### 1.1 Cluster Sharding
To ensure high availability and distributed processing across the cluster, the core entities of the game are implemented using **Akka Cluster Sharding**:
- **`UnitActor` (14 instances):** Represents each unit. The shard key is the unique `unitId` defined in the configuration.
- **`RegionActor` (22 instances):** Represents each region on the map. Shard key is the `regionId`.
- **`PathActor` (35 instances):** Represents the paths between regions. Shard key is the `pathId`.

### 1.2 Cluster Singletons
Some actors need to coordinate global game states or hold strictly confidential information that should not be partitioned randomly:
- **`RingBearerActor`:** Holds the true region of the Ring Bearer. Since the Ring Bearer's location is the core secret of the game, centralizing this state in a singleton prevents accidental leakage of the location via distributed logs.
- **`WorldStateActor`:** Orchestrates the 13-step turn processing at the end of each turn.
- **`GameSessionActor`:** Triggers the end of turn every 60 seconds.

## 2. Event Sourcing and Persistence

The cluster uses `inmem` journal for presentation stability (bypassing Alpine Linux `leveldb` native library crashes), though the architecture fully supports LevelDB or Cassandra via standard `EventSourcedBehavior`.
Actors never mutate state directly; they emit Events (e.g., `RouteAssigned`, `PathStatusChanged`) which are persisted and then applied to the state. This guarantees crash-recovery (A1 requirement).

## 3. The Kafka Event Backbone

Kafka is used to decouple the browser UI and the backend Game Engine:
- `game.orders.raw`: UI sends POST requests to the HTTP server, which publishes raw orders here.
- `game.orders.validated`: Akka consumers process raw orders, validate them, and push them here.
- `game.broadcast`: Used to stream the `WorldStateSnapshot` to both players via Server-Sent Events (SSE).

## 4. Analysis Endpoints Decision (Section 22.1)

The specification requires providing `/analysis/routes` (Light Side) and `/analysis/intercept` (Dark Side) endpoints. The architecture allows two approaches: WorldStateActor calculation, Dedicated AnalysisActors, or Akka Streams / Fan-out.

**Chosen Approach:** *Akka Futures for Concurrent Fan-out/Fan-in Computation*

**Justification:**
Instead of centralizing the calculation inside the `WorldStateActor` (which forces analysis payloads into the global broadcast and risks information leakage), we implemented a dynamic **concurrent fan-out/fan-in** architecture directly in `ApiRouter.scala`. 
When a user requests `/analysis/routes`, the API layer uses `Future.sequence` to broadcast asynchronous `GetState` queries to 10+ `RegionActor` instances and 9+ `PathActor` instances in parallel. It then aggregates their state responses to calculate the `riskScore` using the rubric formula.
1. The analysis is generated **on-demand** only when the specific player clicks "Refresh Analysis".
2. The distributed cluster load is spread evenly, as the router queries the individual shards holding the regions/paths concurrently rather than blocking a singleton actor.
3. It natively separates the players, ensuring that the Light Side only requests routes and the Dark Side only requests intercepts.
