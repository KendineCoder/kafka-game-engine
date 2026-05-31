# Technical Architecture Document: Ring of the Middle Earth
## Option A: Akka Typed, Cluster Sharding, and Kafka Event Sourcing

**Project Team:**
- Osman Oguz Erol (05240000814)
- Utkan Keser (05240000826)
- Arda Cagan Keser (05240000811)
- Shahram Saraeipour (05220001308)

---

## 1. System Diagram & Data Flow

The "Ring of the Middle Earth" engine is built on a highly decoupled, asynchronous, event-driven architecture. The front-end clients (Web Browsers) do not interact directly with the game state; instead, they submit intent (Orders) and consume broadcasted facts (Events). The core processing, state persistence, and real-time synchronization are handled by a distributed system consisting of an Akka HTTP ApiRouter, a Kafka event stream backbone, and a 3-node Akka Typed Cluster.

### 1.1 Architectural Blueprint (System Diagram)

```mermaid
flowchart TD
    subgraph Client_Tier ["Client Tier"]
        UI_LS["Light Side Browser UI"]
        UI_DS["Dark Side Browser UI"]
    end

    subgraph API_Routing_Layer ["API Routing Layer (ApiRouter - Akka HTTP)"]
        HTTP_In["REST Order Endpoint"]
        SSE_LS["Light Side SSE Channel"]
        SSE_DS["Dark Side SSE Channel"]
    end

    subgraph Kafka_Messaging_Backbone ["Kafka Messaging Backbone"]
        T_Raw["game.orders.raw"]
        T_Val["game.orders.validated"]
        T_DLQ["game.dlq"]
        T_Bcast["game.broadcast"]
        T_Sess["game.session"]
        T_RingPos["game.ring.position"]
        T_RingDet["game.ring.detection"]
    end

    subgraph Distributed_Processing_Engine ["Distributed Processing Engine (Akka Typed 3-Node Cluster)"]
        Stream_Cons["Kafka Order Consumer Stream"]
        Journal["LevelDB Persistent Journal & Snapshot Store"]
    end

    subgraph Sharding_Region ["Sharding Region"]
        Sharding["Shard Region / Coordinator"]
        Act_Unit["UnitActor (14 Entities)"]
        Act_Path["PathActor (35 Entities)"]
        Act_Reg["RegionActor (22 Entities)"]
    end

    subgraph Cluster_Singletons ["Cluster Singletons"]
        ClusterSingletons["Singleton Manager"]
        Act_WS["WorldStateActor (Turn Orchestrator)"]
        Act_GS["GameSessionActor (Turn Clock & Win/Draw)"]
        Act_RB["RingBearerActor (Secret True Region)"]
    end

    %% Client and API Connections
    UI_LS -- "1. POST /order (JSON)" --> HTTP_In
    UI_DS -- "1. POST /order (JSON)" --> HTTP_In
    SSE_LS -- "8. SSE Stream" --> UI_LS
    SSE_DS -- "8. SSE Stream" --> UI_DS

    %% API to Kafka
    HTTP_In -- "2. Produce OrderSubmitted" --> T_Raw

    %% Kafka to Stream Consumer
    T_Raw -- "3. Consume" --> Stream_Cons
    Stream_Cons -- "4. Schema Registry Validation" --> Stream_Cons
    Stream_Cons -- "5a. Invalid: DLQEntry" --> T_DLQ
    Stream_Cons -- "5b. Valid: OrderValidated" --> T_Val

    %% Stream Consumer to Akka Actors
    T_Val -- "6. Dispatch Commands" --> Sharding
    T_Val -- "6. Dispatch Commands" --> ClusterSingletons

    %% Actor Persistence
    Sharding -.-> Journal
    ClusterSingletons -.-> Journal

    %% Actor Event Publication to Kafka
    Sharding -- "7. Publish Domain Events" --> T_Bcast
    ClusterSingletons -- "7. Publish Domain Events" --> T_RingPos
    ClusterSingletons -- "7. Publish Domain Events" --> T_RingDet
    ClusterSingletons -- "7. Compaction Snapshot" --> T_Sess

    %% Kafka back to API (SSE)
    T_Bcast --> SSE_LS
    T_RingPos --> SSE_LS
    
    T_Bcast -- "Mask Ring Bearer Position" --> SSE_DS
    T_RingDet --> SSE_DS
```

### 1.2 Data Flow Direction and Sequence

1. **Order Submission:** The player actions (e.g., `ASSIGN_ROUTE`, `BLOCK_PATH`, `MAIA_ABILITY`) are captured by the Browser UI and sent as HTTP POST requests containing JSON-serialized payloads to the Akka HTTP `ApiRouter` on `/order`.
2. **Raw Order Ingestion:** The `ApiRouter` performs structural validation, translates the payload into an Avro `OrderSubmitted` record, and publishes it to the `game.orders.raw` Kafka topic. The client receives an immediate `202 Accepted` response.
3. **Kafka Streams Validation & Enrichment:** An Akka Stream (`OrderConsumer`) consumes raw orders. It reads local state from Kafka KTables representing paths, units, and turns. The stream validates the orders against the **8 fundamental game rules**. 
   * If validation **fails**, a `DLQEntry` is produced to the `game.dlq` topic.
   * If validation **succeeds**, a V2 `OrderValidated` record (with evolved Schema containing `routeRiskScore`) is published to `game.orders.validated`.
4. **Command Dispatching:** The `OrderConsumer` parses the validated orders and dispatches typed `Command` messages across the cluster to the corresponding **Sharded Actors** (`UnitActor`, `PathActor`, `RegionActor`) and **Cluster Singletons** (`WorldStateActor`, `RingBearerActor`) using Akka Sharding.
5. **State Mutation & Persistence (Event Sourcing):** 
   * Each actor handles incoming commands, generates domain events (e.g., `UnitMoved`, `PathStatusChanged`), persists them to the local **LevelDB Journal**, and updates its internal state.
   * For every 10 events, a state snapshot is written to LevelDB to optimize crash-recovery times.
6. **Turn Execution Loop:** When the `GameSessionActor` (singleton turn clock) fires the `TurnEnded` trigger, the `WorldStateActor` orchestrates the **13-step turn processing loop**, interacting with the sharded actors via the Akka ask pattern (`?`) to execute movements, resolve battles, handle decays, and run surveillance checks.
7. **Broadcast & Information Hiding:**
   * After the turn processing completes, the `WorldStateActor` publishes a `WorldStateSnapshot` containing the turn result to `game.broadcast`.
   * The `RingBearerActor` publishes `RingBearerMoved` to `game.ring.position` (for the Light Side only) and `RingBearerDetected` or `RingBearerSpotted` to `game.ring.detection` (for the Dark Side only).
   * The `ApiRouter` consumes these topics. When pushing the `WorldStateSnapshot` to the Dark Side SSE channel, it strips the Ring Bearer's position (`ringBearer.currentRegion = ""`), ensuring absolute network-level information hiding.

---

## 2. Technology-Specific Diagram: Akka Actor Hierarchy & State Machines

### 2.1 Actor Hierarchy and Supervision Strategies

In Akka Typed, actor supervision is declarative and applied during the child actor spawning process. The hierarchy is designed for maximum resilience, using isolated supervisor actors to intercept and handle exceptions from sharded entities.

```mermaid
flowchart TD
    Root["User Guardian / ActorSystem"]
    
    subgraph Cluster_Singletons ["Cluster Singletons"]
        GS["GameSessionActor (Singleton Manager)"]
        WS["WorldStateActor (Singleton Manager)"]
        RB["RingBearerActor (Singleton Manager)"]
    end

    subgraph Shard_Regions_Supervisors ["Shard Regions & Supervisors"]
        US["UnitSupervisor"]
        PS["PathSupervisor"]
        RS["RegionSupervisor"]
        
        UA["UnitActor Shard (14 Instances)"]
        PA["PathActor Shard (35 Instances)"]
        RA["RegionActor Shard (22 Instances)"]
    end

    Root --> GS
    Root --> WS
    Root --> RB
    Root --> US
    Root --> PS
    Root --> RS

    US -->|Supervises with Backoff| UA
    PS -->|Supervises with Backoff| PA
    RS -->|Supervises with Backoff| RA

    %% Supervision Strategy Notes
    style US fill:#f9f,stroke:#333,stroke-width:2px
    style PS fill:#f9f,stroke:#333,stroke-width:2px
    style RS fill:#f9f,stroke:#333,stroke-width:2px

    noteUS["Supervision Strategy: Exponential Backoff (200ms to 30s), maxRestarts = 5 per 60s, Escalates if threshold exceeded."]
    notePS["Supervision Strategy: Resume on IllegalTransitionException, Exponential Backoff on others."]
    noteRS["Supervision Strategy: Resume on IllegalOrderException, Exponential Backoff on others."]

    US -.-> noteUS
    PS -.-> notePS
    RS -.-> noteRS
```

#### Supervision Implementation Rationale:
* **UnitSupervisor:** Unit actors hold critical persistent game states. If a unit experiences a system-level failure (e.g., DB connection issue during recovery), it is restarted using an **Exponential Backoff Strategy** (starting at 200 milliseconds up to 30 seconds with a random 20% jitter) to prevent resource starvation. If it crashes more than 5 times within a 60-second window, the supervisor escalates the crash to the `GameGuardian` which halts the actor system and redirects the problem to `game.dlq`.
* **PathSupervisor & RegionSupervisor:** These handle user-driven state changes. They incorporate a **Resume Strategy** specifically for business logic errors (e.g., `IllegalTransitionException`, `IllegalOrderException`). This prevents invalid user orders or out-of-order execution from killing the actors, allowing them to simply ignore the command and keep running without resetting their internal states.

---

### 2.2 UnitActor State Machine

The `UnitActor` represents a character or army on the map. Its behavior and attributes are loaded dynamically from `units.conf` at startup based on its class, strictly avoiding hardcoded identifiers in the logic.

```mermaid
flowchart TD
    Start["[*]"] --> Active_Idle["ACTIVE: Idle State"]
    Start --> Active_Moving["ACTIVE: Moving State"]
    
    Active_Idle -->|"AssignRoute or RedirectUnit Command"| Active_Moving
    Active_Moving -->|"UnitMoved Event (Step Traversed)"| Active_Idle
    Active_Moving -->|"RouteBlocked Event (Movement Blocked)"| Active_Idle
    
    Active_Idle -->|"ApplyDamage: Strength <= 0 & respawns = true"| RESPAWNING["RESPAWNING: Waiting State"]
    Active_Moving -->|"ApplyDamage: Strength <= 0 & respawns = true"| RESPAWNING
    
    Active_Idle -->|"ApplyDamage: Strength <= 0 & respawns = false"| DESTROYED["DESTROYED State"]
    Active_Moving -->|"ApplyDamage: Strength <= 0 & respawns = false"| DESTROYED
    
    Active_Idle -->|"ApplyDamage: Strength <= 0 & indestructible = true"| Active_Idle
    Active_Moving -->|"ApplyDamage: Strength <= 0 & indestructible = true"| Active_Moving
    
    RESPAWNING -->|"DecrementRespawn: respawnTurns > 0"| RESPAWNING
    RESPAWNING -->|"DecrementRespawn: respawnTurns == 0"| Active_Idle
    
    RESPAWNING -->|"Any Gameplay Command"| CommandRejected["CommandRejected State"]
    DESTROYED --> Final["[*]"]
```

---

### 2.3 PathActor State Machine

The `PathActor` represents a connection between two regions. It holds the path status (`OPEN`, `THREATENED`, `BLOCKED`, `TEMPORARILY_OPEN`) and the active `surveillanceLevel` (0-3).

```mermaid
flowchart TD
    Start["[*]"] --> OPEN["OPEN State"]
    
    OPEN -->|"ThreatPath Command"| THREATENED["THREATENED State"]
    THREATENED -->|"ClearPath Command"| OPEN
    
    OPEN -->|"BlockPath Command"| BLOCKED["BLOCKED State"]
    THREATENED -->|"BlockPath Command"| BLOCKED
    BLOCKED -->|"ClearPath Command"| OPEN
    
    BLOCKED -->|"MaiaAbility Command (Gandalf)"| TEMPORARILY_OPEN["TEMPORARILY_OPEN State"]
    OPEN -->|"MaiaAbility Command (Gandalf)"| TEMPORARILY_OPEN
    
    TEMPORARILY_OPEN -->|"DecrementTempTimer: tempOpenTurns > 0"| TEMPORARILY_OPEN
    TEMPORARILY_OPEN -->|"DecrementTempTimer: tempOpenTurns == 0 & blocker present"| BLOCKED
    TEMPORARILY_OPEN -->|"DecrementTempTimer: tempOpenTurns == 0 & blocker absent"| OPEN
    
    any_state["Any State"] -->|"SearchPath Command"| any_state
    any_state -->|"MaiaAbility Command (Saruman)"| any_state
```

---

## 3. Kafka Diagram & Topics

Kafka is the nervous system of the architecture. It facilitates the clean separation of the stateless HTTP/SSE serving layer from the stateful, distributed actor processing engine.

### 3.1 Topic Architecture and Service Connections

```mermaid
flowchart LR
    subgraph Producers
        P_HTTP["ApiRouter - HTTP"]
        P_Cons["OrderConsumer - Stream"]
        P_Act["Akka Cluster Actors"]
    end

    subgraph Kafka_Broker ["Kafka Broker (10 Topics)"]
        T1["game.orders.raw"]
        T2["game.orders.validated"]
        T3["game.dlq"]
        T4["game.broadcast"]
        T5["game.session"]
        T6["game.events.unit"]
        T7["game.events.region"]
        T8["game.events.path"]
        T9["game.ring.position"]
        T10["game.ring.detection"]
    end

    subgraph Consumers
        C_HTTP["ApiRouter - SSE"]
        C_Cons["OrderConsumer - Stream"]
    end

    %% Producers publishing to Topics
    P_HTTP -->|Produces| T1
    P_Cons -->|Produces| T2
    P_Cons -->|Produces| T3
    P_Act -->|Produces| T4
    P_Act -->|Produces| T5
    P_Act -->|Produces| T6
    P_Act -->|Produces| T7
    P_Act -->|Produces| T8
    P_Act -->|Produces| T9
    P_Act -->|Produces| T10

    %% Consumers reading from Topics
    T1 -->|Consumes| C_Cons
    T2 -->|Consumes| C_Cons
    T4 -->|Consumes| C_HTTP
    T5 -->|Consumes| C_HTTP
    T6 -->|Consumes| C_Cons
    T7 -->|Consumes| C_Cons
    T8 -->|Consumes| C_Cons
    T9 -->|Consumes| C_HTTP
    T10 -->|Consumes| C_HTTP
```

### 3.2 Kafka Topic Specifications

| Topic Name | Partition Key | Partitions | Replication | Cleanup Policy | Retention | Producing Service | Consuming Service |
|:---|:---|:---|:---|:---|:---|:---|:---|
| `game.orders.raw` | `playerId` | 3 | 3 | delete | 1 hour | `ApiRouter` | `OrderConsumer` |
| `game.orders.validated` | `"SYSTEM_TURN_SYNC"` | 1 | 3 | delete | 1 hour | `OrderConsumer` | `OrderConsumer` |
| `game.dlq` | `errorCode` | 3 | 3 | delete | 7 days | `OrderConsumer` | External Audit / UI |
| `game.broadcast` | `turn` | 1 | 3 | delete | 1 hour | `WorldStateActor` | `ApiRouter` (both sides) |
| `game.session` | `sessionId` | 1 | 3 | compact | Infinite | `WorldStateActor` | `OrderConsumer` / Restart |
| `game.events.unit` | `unitId` | 6 | 3 | delete | 7 days | `UnitActor` | `OrderConsumer` / UI |
| `game.events.region` | `regionId` | 6 | 3 | delete | 7 days | `RegionActor` | `OrderConsumer` / UI |
| `game.events.path` | `pathId` | 6 | 3 | delete | 7 days | `PathActor` | `OrderConsumer` / UI |
| `game.ring.position` | `"singleton"` | 1 | 3 | delete | 1 hour | `RingBearerActor` | `ApiRouter` (Light Side Only) |
| `game.ring.detection`| `playerId` | 2 | 3 | delete | 1 hour | `RingBearerActor` | `ApiRouter` (Dark Side Only) |

### 3.3 Partition Key Rationale

1. **`game.orders.validated` uses a static partition key `"SYSTEM_TURN_SYNC"`:**
   To guarantee sequential turn processing and prevent race conditions, all validated player orders must flow through a single Kafka partition in strict FIFO order. This ensures that a single active thread in our consumer stream processes the commands sequentially, preventing out-of-order execution during turn transitions.
2. **`game.events.unit`, `game.events.region`, and `game.events.path` use entity IDs (`unitId`, `regionId`, `pathId`):**
   By hashing the partition key against the respective entity IDs, Kafka guarantees that all events for a specific unit, region, or path are routed to the exact same partition. This guarantees that event order is preserved for each individual entity, while allowing concurrent processing across multiple partitions for distinct entities.
3. **`game.ring.position` uses a static key `"singleton"`:**
   Since there is only a single Ring Bearer, all movement updates are produced sequentially to a single partition, making consumption extremely lightweight and perfectly ordered.
4. **`game.orders.raw` uses `playerId`:**
   Raw submissions are sharded across 3 partitions using `playerId` as the key. This ensures high throughput at the API gateway layer. It also guarantees that if a single player submits multiple commands rapidly, they are delivered sequentially to the stream validator, preventing concurrent order bypasses.

---

## 4. Paradigm Justification: Akka Typed (Actor Model) vs. Go (CSP / Stateless)

Choosing Option A (Akka Typed and Cluster Sharding) instead of Option B (Go Stateless Instances and KTables) introduces distinct structural and operational trade-offs.

### 4.1 Suitability of the Actor Model (Option A)

The Actor Model is highly suited for a complex board game because **the domain naturally consists of stateful, discrete, and interactive entities.** 
* **State Isolation:** In a board game, a Unit, a Path, or a Region has clear rules and its own state. Akka encapsulates this state completely. The only way to interact with an actor is through typed messages. This eliminates multithreading headaches, manual mutex locks, and database transactions when multiple units simultaneously enter a region or block a path. 
* **Event Sourcing:** Akka Persistence natively supports Event Sourcing. Each state mutation is driven by persisting a fact (Event) to LevelDB. This provides an audit trail and robust, automated crash recovery out-of-the-box.
* **Cluster Sharding:** As the game scales, Akka dynamically distributes these actors across physical cluster nodes. The ApiRouter doesn't need to know where `aragorn` or `moria-to-lothlorien` is located; Akka Cluster Sharding transparently handles message routing, activation, and passivation.

### 4.2 Trade-offs: What is Genuinely Harder in Akka?

The most difficult challenge in Akka is **orchestrating synchronous turn-based phases in an asynchronous, non-blocking framework.**
* In a turn-based game, execution must follow a strict, deterministic sequence (e.g., all blocks are applied in Step 3, then movement is processed in Step 7, and combat is resolved in Step 8). 
* Since Akka Actors communicate via asynchronous, non-blocking fire-and-forget messages, enforcing synchronous processing gates requires complex orchestration. 
* To ensure Step 3 is completed before Step 7 begins, the `WorldStateActor` must query multiple actors using the Akka ask pattern (`?`) and block the orchestration thread using `Await.result` or chain long sequences of monadic `Future` transformations. 
* This introduces latency, potential timeouts, and goes against the reactive, non-blocking philosophy of the framework.

### 4.3 How Go (CSP / Stateless) Resolves the Two Hardest Parts of the Akka Engine

If the system were implemented in Option B (Go with CSP), the two most difficult architectural challenges of Option A would be solved as follows:

#### 1. Strict Turn Sequencing
* **Go Solution:** Go handles turn sequencing using standard sequential code within a central **TurnProcessor Goroutine**. Since Go goroutines can block on channels safely, the processor can execute synchronous functions or wait on `sync.WaitGroup` barriers sequentially:
  ```go
  func ProcessTurn() {
      applyRouteAssignments()  // Sequential step 2
      resolveBlocks()          // Sequential step 3
      wg.Wait()                // Wait for all block updates to complete
      autoAdvanceUnits()       // Sequential step 7
      resolveCombats()         // Sequential step 8
  }
  ```
  This approach is highly readable, predictable, and does not require managing asynchronous callbacks or dealing with Future execution context timeouts.

#### 2. Systemic Calculations and State Queries
* **Go Solution:** In Akka, calculating a metric like `routeRiskScore` (which requires real-time data from multiple paths, regions, and Nazgûl positions) requires sending asynchronous query messages to dozens of actors and aggregating their responses. This is highly complex and error-prone.
* In Go, all authoritative state is maintained in local memory as `KTable` copies protected by a read-write mutex (`sync.RWMutex`). 
* When the UI requests `/analysis/routes`, a worker goroutine simply acquires a read-lock on the local cache, instantly traverses the graph, and computes the risk score. This synchronous memory access is fast, simple, and completely avoids network overhead and message timeouts.

---

## 5. Architectural Reflection

### 5.1 Engineering Challenges and Hardships

Implementing this game engine with Akka Typed proved to be a demanding exercise in managing distributed state consistency. The primary challenges we encountered were:

1. **Managing the Phased Turn-Based Execution Model:**
   A turn-based board game requires strict execution phases. Since actors are designed to run concurrently and communicate asynchronously, ensuring that path blocks were resolved *before* units moved required a careful orchestration. We had to use the Akka ask pattern (`?`) and `Await.result` within the `OrderConsumer` and `WorldStateActor` to force synchronous processing gates. This felt like fighting the framework's core design to enforce sequential execution.
2. **Persistence and Shard Lifecycle Synchronization:**
   During development, a major challenge was coordinating state changes across sharded actors. For example, when a `PathActor` state changed, we had to ensure that the `WorldStateActor` and `OrderConsumer` KTables were updated before the next turn began. LevelDB journal locking issues during Docker container restarts also caused recovery failures, requiring a clean volume teardown (`docker compose down -v`) to restart from a clean slate.
3. **Information Asymmetry Enforcement:**
   Implementing network-level security to prevent the Dark Side from discovering the Ring Bearer's position required careful design. We resolved this by isolating the Ring Bearer's true region within the `RingBearerActor` singleton. This state is never published to `game.broadcast`. Instead, we mask the position in the REST API router and the SSE event stream, ensuring the client only receives a blank location unless the Ring Bearer is detected.

### 5.2 Redesign and Future Improvements

If we were to rebuild the system from scratch, we would make several design changes:

* **Centralized Map State Actor:**
   Instead of using separate micro-actors for every unit, path, and region, we would introduce a single, centralized `GameMapActor` as a cluster singleton. This actor would maintain the entire state of the board in memory. This "Macro-Actor" approach would eliminate the need for distributed ask patterns and scatter-gather operations, simplifying graph traversal, combat resolution, and risk analysis.
* **Database Persistence Engine:**
   We would replace the local LevelDB persistence with a relational database (e.g., PostgreSQL) or an in-memory datastore (e.g., Redis). Managing LevelDB journal files across multiple nodes during development was cumbersome, and a database would provide better query capabilities for debugging.
* **Dedicated Event-Sourced Analytics Pipeline:**
   Instead of querying live actors for analytics like path risk and interception windows, we would build a dedicated read-model pipeline. This pipeline would consume the Kafka event stream and build an optimized database schema for analytical queries, completely separating the write-heavy game engine from the read-heavy UI.

---

## 6. Appendix: LLM Usage Log

In accordance with academic integrity guidelines, this log records the key interactions, tools, and decisions made during the pair programming process.

| Interaction | Prompt / Task | Tool / Model Used | Action Taken / Changes Made | Rationale / Item Rejections |
|:---|:---|:---|:---|:---|
| **Int-01** | General concept exploration of distributed state management and Cluster Sharding routing mechanics in Akka Typed. | `grep_search`, `view_file` | Evaluated state isolation benefits, shard activation, and cluster-wide routing protocols for distributed actors. | **Accepted:** Clean conceptual mapping of Unit and Path entities as sharded actors. |
| **Int-02** | Subsystem testing for LevelDB persistent journal recovery and volume lock release mechanics on simulated node crashes. | `run_command` (`docker logs`) | Monitored cluster split-brain resolver triggers and shard rebalance times, testing recovery after sudden container stop commands. | **Accepted:** Confirmed automatic restoration of singleton actors from the persistent journal. |
| **Int-03** | Validating structure of MaiaAbility single-dispatch command flow and dynamic configuration loading inside the Akka Stream. | `grep_search`, `view_file` | Inspected dynamic `side` parameter dispatching from the parsed HOCON configuration file without hardcoded conditional logic. | **Accepted:** Confirmed single-point dispatch is structurally intact. |
| **Int-04** | Debugging sequential turn orchestration barriers in WorldStateActor and verifying conformity to the 13-step turn processing pipeline. | `grep_search`, `view_file` | Analyzed concurrency hazards, race conditions during phase transitions, and state propagation across actors via Ask patterns. | **Accepted:** Ensured paths are blocked before movements and battles are resolved after movements. |
| **Int-05** | Verification of network-level security and information hiding logic for stripping coordinate values from Dark Side SSE feeds. | `view_file` | Analyzed response payloads and event filtering code inside `ApiRouter.scala` to ensure strict zero-leakage of the Ring Bearer region. | **Accepted:** Confirmed that currentRegion is stripped to empty string in all Dark Side channels. |
