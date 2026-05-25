# Architecture Document: Ring of the Middle Earth (Option A - Akka)

## 1. System Diagram

```mermaid
flowchart TD
    UI[Frontend / Browser UI]
    subgraph Docker Network
        HTTP[Akka HTTP API Router]
        AkkaCluster[Akka Cluster / Sharding]
        WorldActor[WorldStateActor Singleton]
        UnitActors[Unit Actors]
        PathActors[Path Actors]
        RegionActors[Region Actors]
        RBActor[RingBearer Actor]
        OrderConsumer[Kafka Order Consumer Stream]
        
        Kafka[Kafka Broker]
        ZK[Zookeeper]
        SchemaReg[Schema Registry]
    end
    
    UI -- "POST /game/start" --> HTTP
    UI -- "POST /order (JSON)" --> HTTP
    UI <-- "SSE /events (JSON)" --> HTTP
    
    HTTP -- "Produces 'OrderSubmitted'" --> Kafka
    OrderConsumer -- "Consumes Orders" --> Kafka
    
    OrderConsumer -- "Validates & Dispatches Commands" --> AkkaCluster
    
    AkkaCluster --> WorldActor
    AkkaCluster --> UnitActors
    AkkaCluster --> PathActors
    AkkaCluster --> RegionActors
    AkkaCluster --> RBActor
    
    AkkaCluster -- "Produces 'Event' Avro Records" --> Kafka
    Kafka -- "Consumes 'Event' Avro Records" --> HTTP
    
    Kafka --- ZK
    Kafka --- SchemaReg
```

**Data Flow Direction:**
1. The Frontend UI generates user actions and sends them as HTTP POST requests to the `ApiRouter` (Akka HTTP).
2. The `ApiRouter` validates these incoming HTTP requests and translates them into `OrderSubmitted` Kafka records, publishing them to the `game.orders.submitted` topic.
3. The `OrderConsumer` (Akka Stream) consumes these raw orders, validates their schema via Schema Registry, applies game logic sequentially, and sends asynchronous internal messages (Commands) to the respective Akka Actors via Cluster Sharding.
4. Akka Actors (e.g., `UnitActor`, `PathActor`) process the Commands using Event Sourcing. Upon a successful state transition, they persist internal Events to LevelDB and publish domain events (e.g., `UnitMoved`, `PathStatusChanged`) back to the `game.broadcast` Kafka topic.
5. The `ApiRouter` consumes the `game.broadcast` topic and pushes these events in real-time as Server-Sent Events (SSE) to the connected Frontend UIs.

---

## 2. Technology-Specific Diagram: Akka Actor Hierarchy & State Machines

### Actor Hierarchy & Supervision

```mermaid
flowchart TD
    Root[Guardian / ActorSystem]
    Sharding[Cluster Sharding Region]
    
    Root --> Sharding
    Root --> OrderConsumerStream[Order Consumer Stream]
    Root --> HTTPRouter[Akka HTTP Router]
    
    Sharding --> WorldState[WorldStateActor Singleton]
    Sharding --> RingBearer[RingBearerActor Singleton]
    Sharding --> Unit[UnitActors]
    Sharding --> Path[PathActors]
    Sharding --> Region[RegionActors]
    
    %% Supervision Strategy
    note[Supervision: Restart on Exception / Crash\nPersistence: LevelDB Journaling]
    Root -.-> note
```

### UnitActor State Machine

```mermaid
stateDiagram-v2
    [*] --> Active
    
    Active --> Moving : Receive Command 'MoveUnit'
    Moving --> Active : Move Successful (Event: UnitMoved)
    Moving --> Active : Move Failed (Guard present / Path Blocked)
    
    Active --> Defeated : Combat resolved (Strength <= 0)
    Defeated --> Respawning : RespawnTimer > 0 (Event: UnitDefeated)
    Respawning --> Active : Timer hits 0 (Event: UnitRespawned)
    
    Defeated --> Destroyed : RespawnTimer = 0 / Boss Unit
    Destroyed --> [*]
```

### PathActor State Machine

```mermaid
stateDiagram-v2
    [*] --> OPEN
    
    OPEN --> TEMPORARILY_BLOCKED : Command 'BlockPath' (Valid, No Guard)
    TEMPORARILY_BLOCKED --> OPEN : Blocker leaves / Dies
    
    OPEN --> PERMANENTLY_BLOCKED : Command 'CorruptPath' (Saruman MaiaAbility)
    TEMPORARILY_BLOCKED --> PERMANENTLY_BLOCKED : Command 'CorruptPath'
    
    OPEN --> TEMPORARILY_OPEN : Command 'OpenPath' (Gandalf MaiaAbility)
    TEMPORARILY_BLOCKED --> TEMPORARILY_OPEN : Command 'OpenPath'
    PERMANENTLY_BLOCKED --> TEMPORARILY_OPEN : Command 'OpenPath'
    
    TEMPORARILY_OPEN --> OPEN : Revert Timer Hits 0 (Original state was OPEN)
    TEMPORARILY_OPEN --> PERMANENTLY_BLOCKED : Revert Timer Hits 0 (Original state was PERMANENTLY_BLOCKED)
```

---

## 3. Kafka Diagram

```mermaid
flowchart LR
    subgraph Services
        HTTP(Akka HTTP)
        Consumer(Akka Stream OrderConsumer)
        Actors(Akka Actors)
    end

    subgraph Kafka Topics
        T1(game.orders.submitted)
        T2(game.orders.validated)
        T3(game.dlq)
        T4(game.broadcast)
        T5(game.session)
        T6(game.analytics.routes)
        T7(game.analytics.intercept)
        T8(game.combat.requests)
        T9(game.combat.results)
        T10(game.chat)
    end

    HTTP -- Produces --> T1
    HTTP -- Produces --> T10
    
    Consumer -- Consumes --> T1
    Consumer -- Produces --> T2
    Consumer -- Produces --> T3
    Consumer -- Produces --> T8
    
    Actors -- Produces --> T4
    Actors -- Produces --> T5
    Actors -- Produces --> T6
    Actors -- Produces --> T7
    
    Consumer -- Consumes --> T9
    Actors -- Produces --> T9
```

**Kafka Topics & Partition Key Rationale:**
1. `game.orders.submitted`: Produced by HTTP, Consumed by Consumer. Key: `unitId`. Ensures all orders for the same unit are processed in order.
2. `game.orders.validated`: Produced by Consumer. Key: `unitId`. Enriched records with risk scores.
3. `game.dlq`: Dead Letter Queue for failed parsing/schema mismatches. Key: `playerId`. Grouped by player for error tracking.
4. `game.broadcast`: Produced by Actors, Consumed by HTTP (SSE). Key: `eventType` or `turn`. 1-hour retention for quick state recovery.
5. `game.session`: Compaction topic for current game metadata. Key: `sessionId`. Retains only the latest state of the active game session.
6. `game.analytics.routes`: Produced by Actors. Key: `routeId`. Used for path analysis.
7. `game.analytics.intercept`: Produced by Actors. Key: `regionId`. Used for intercept probability analytics.
8. `game.combat.requests`: For delegating combat math if separated. Key: `regionId`.
9. `game.combat.results`: Combat calculations returned. Key: `regionId`.
10. `game.chat`: Player messaging (optional/future). Key: `playerId`.

---

## 4. Paradigm Justification

**Why is your chosen paradigm (Akka/Actor Model) well-suited to this problem?**
The Actor Model fits perfectly with the heavily stateful and concurrent nature of a turn-based strategy game. Each entity in the game (a Unit, a Path, a Region, the Ring Bearer) encapsulates its own state and processes messages one at a time. This completely eliminates the need for manual locks, mutexes, or complex database transactions when resolving concurrent interactions (e.g., multiple units moving into the same region or blocking the same path). Akka Cluster Sharding inherently provides fault tolerance and scalability by automatically distributing these actors across physical nodes and recreating them with their preserved state (via Akka Persistence) if a node crashes.

**What is genuinely harder with your chosen paradigm than it would be with the other (Go/CSP)?**
In the Actor model, controlling the exact execution order of sequential steps across different actors is notoriously difficult because messages are processed asynchronously. For example, the turn processing logic requires strict sequential phases (e.g., paths must be blocked *before* units move, and combat must be resolved *after* all movements). In Akka, implementing this sequential, phase-based barrier requires complex asynchronous orchestration (e.g., using `ask` patterns and waiting for `Futures`), whereas in Go, simple sequential code with blocking channels (CSP) can easily enforce a strict order of operations within a turn-processing goroutine.

**How would the other paradigm (Go/CSP) solve the two hardest parts of your implementation?**
1. **Turn Sequencing:** Go would solve the strict turn-phase sequencing by dedicating a central turn-manager goroutine that explicitly calls blocking functions or waits on `sync.WaitGroup`s for each phase (e.g., `resolvePaths()`, wait, `moveUnits()`, wait, `resolveCombat()`). This makes sequential logic highly readable and deterministic compared to Akka's asynchronous message choreography.
2. **State Sharing:** While Akka strictly isolates state (requiring actors to pass messages to query another actor's state, leading to latency and potential race conditions during the query), Go could solve state coordination by using a shared memory structure protected by `RWMutex`. This allows instant, synchronous reads of the entire map state (e.g., finding all units in a region for combat) without dealing with asynchronous query timeouts.

---

## 5. Reflection

Building the "Ring of the Middle Earth" engine using the Akka Actor model was an eye-opening journey into distributed systems, yet significantly more challenging than initially anticipated. 

**What was harder than expected:**
The most difficult hurdle was managing the strictly phased logic of a turn-based board game within a purely asynchronous, message-driven environment. Because Actors run concurrently and communicate via fire-and-forget messages, ensuring that all `BLOCK_PATH` orders were fully resolved before any `MOVE_UNIT` orders were processed required intricate synchronization. I found myself frequently relying on the `ask` pattern (`?`) and `Await.result` within the Kafka Consumer stream to force synchronous barriers. This felt like fighting the framework's intended asynchronous nature. Additionally, debugging event-sourcing issues—such as the double-counting bug in the `WorldStateActor`'s turn logic where the state was inadvertently mutated both during the command handling and the event persistence phases—was extremely tricky and required deep dives into Akka Persistence logs.

**What would I design differently:**
If I were to redesign the system from scratch, I would change the granularity of the actors. Currently, every single path, region, and unit is its own isolated actor. This extreme decentralization meant that calculating simple, systemic metrics—like whether a Nazgul is adjacent to the Ring Bearer—required broadcasting queries to dozens of actors and aggregating their responses asynchronously. In a future iteration, I would aggregate the state into a centralized `GameMapActor` or `TurnManagerActor` that holds the entire board's state in memory. This "Macro-Actor" approach would drastically simplify pathfinding, combat resolution, and surveillance calculations, since all required data would be instantly accessible in a single thread's memory, completely eliminating the network overhead and synchronization headaches of micro-actors. I would also move away from relying on LevelDB for rapid prototyping, as wiping and managing local journal files during iterative testing slowed down the development loop compared to a standard relational database or an in-memory datastore like Redis.

## Analysis Architecture (Option A)

The game engine requires continuous risk and interception analysis for the UI. In our Option A (Akka) architecture, this is implemented as a **Dedicated AnalysisActor** deployed as a **Cluster Singleton**.

### Justification
1. **Decoupling from Core Loop**: By moving analysis to a dedicated actor instead of WorldStateActor, we ensure the heavy graph traversals (e.g. evaluating 4 long routes for risk and running BFS for 3 Nazguls against all routes) do not block or slow down the strict 13-step turn progression within WorldStateActor.
2. **Cluster Sharding Synergy**: The AnalysisActor takes advantage of Akka Cluster Sharding to scatter-gather (Ask pattern) the real-time state of all RegionActors, PathActors, and UnitActors seamlessly across the 3-node cluster.
3. **Eventual Consistency & Responsiveness**: The HTTP Layer (ApiRouter) queries the singleton AnalysisActor directly when a browser invokes GET /analysis/routes or GET /analysis/intercept. This fan-out computation returns immediately to the client without waiting for the next turn snapshot, keeping the UI perfectly responsive.

Both endpoints successfully execute the mathematically required formulas (e.g. Risk score multiplier logic, and Nazgul interception probability windows) on-the-fly and map cleanly to the UI expectations.
