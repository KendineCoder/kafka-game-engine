# Ring of the Middle Earth - Architecture Document

## Overview
This document describes the architecture of the Game Engine developed using Akka and Kafka Streams (Option A). The engine acts as the backend for the "Ring of the Middle Earth" game, providing real-time state management, rule validation, and combat resolution.

## Components

### 1. Kafka Streams (Data Validation & Enrichment)
- **Topology 1 (Validation)**: Consumes raw orders from `game.orders.raw`. Validates them against current turn, unit states, and path states (read via GlobalKTable/KTable). Emits valid orders to `game.orders.validated` and invalid ones to `game.dlq`.
- **Topology 2 (Risk Analysis)**: Enriches valid orders by calculating a `routeRiskScore` based on region threat levels, surveillance, and blocked paths. Schema evolution is supported by adding this as an optional field in V2 of the Avro schema.

### 2. Akka Cluster (State Management)
- **UnitActor**: Manages individual unit state, handles routing, damage, and death/respawning. Event-sourced with `UnitMoved`, `UnitDamaged`, etc.
- **PathActor**: Manages path statuses (`OPEN`, `THREATENED`, `BLOCKED`, `TEMPORARILY_OPEN`). Evaluates `MaiaAbility` (Gandalf/Saruman).
- **RegionActor**: Manages region control and combat resolution. Modifies combat rolls based on terrain and unit types.
- **RingBearerActor**: Singleton tracking the true location and exposure of the Ring Bearer. Emits detection events based on Nazgul proximity and Sauron's amplifier.
- **WorldStateActor**: Aggregates state and emits `WorldStateSnapshot` every turn.
- **AnalysisActor**: Singleton providing route risks and Nazgul interception plans.

### 3. Akka HTTP & SSE (API)
- Exposes REST endpoints for dispatching orders and querying analysis.
- Provides SSE (Server-Sent Events) for real-time game state updates.
- Implements **Information Hiding**: Dark side clients receive a masked state where `RingBearerRegion` is an empty string, while Light side receives the true region.

## Design Decisions
- **No Hardcoded Unit IDs**: The engine logic exclusively uses `unitClass` and `side` to determine behavior, allowing generic expansion.
- **Idempotent Producer**: `GameOver` and other events are produced with `enable.idempotence=true` to prevent duplicates during engine crashes.
- **Single Maia Order**: Both Gandalf and Saruman use a unified `MaiaAbility` order, ensuring the system treats abilities generically, varying effect by the initiator's side.
- **Analysis Engine Approach**: A dedicated `AnalysisActor` was implemented to serve the `/analysis/routes` and `/analysis/intercept` endpoints, rather than calculating them synchronously in the `WorldStateActor` at every turn end or using Akka Streams. This dedicated actor approach was chosen because:
  1. **Decoupling**: The `WorldStateActor` remains focused purely on aggregating state and turn transitions, avoiding expensive $O(N \times M)$ route analysis algorithms which could block the turn processing thread.
  2. **On-Demand Scalability**: Route risks and Nazgul interception scores are only computed when actively queried by the UI clients, saving CPU cycles when the UI is not actively fetching data.
  3. **Concurrency**: The `AnalysisActor` uses the Ask pattern to gather the latest states from `PathActor` and `UnitActor` concurrently, taking full advantage of Akka's non-blocking concurrency for fan-out/fan-in operations without the overhead of maintaining a complex Akka Streams topology for stateless queries.
