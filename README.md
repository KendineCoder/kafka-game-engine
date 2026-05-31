# Ring of the Middle Earth — Distributed Turn-Based Strategy Game

This repository contains our term project submission for the Distributed Application Development course.

## Project Team
* Osman Oğuz Erol (05240000814)
* Utkan Keser (05240000826)
* Arda Çağan Keser (05240000811)
* Shahram Saraeıpour (05220001308)

## Technology Choice (Required)
*   Selected Option: Option A — Akka Typed, Akka Cluster Sharding, and Kafka Event Sourcing
*   Justification: The Actor Model is uniquely suited to board game states, ensuring clean thread-safe state isolation across regions, paths, and units without traditional database transaction locks. State resilience is achieved using Event Sourcing via Akka Persistence (LevelDB) and Kafka brokers.

---

## Project Presentation Video (Video Anlatımı)
*   Google Drive Link: [Click here to watch the presentation video](https://drive.google.com/file/d/1y2w3eTEzHQftAb_9LBBPoYaOpnGcOPD0/view?usp=sharing)

