# Eterna Matchmaker Engine

A high-performance, concurrent 5v5 matchmaking engine built in Rust. This service is designed to ingest thousands of concurrent player requests, utilizing lock-free data structures and a zero-copy memory swap pattern to eliminate thread contention while guaranteeing high match quality.

## 🛠️ Architecture & Engineering Solutions

### 1. The Concurrency Model (Zero-Blocking Ingestion)
The primary challenge of a matchmaker is preventing the ingestion stream from being bottlenecked by the matching algorithm. 
* **Solution:** We decoupled player ingestion from time-tracking. When a player joins, their lightweight data (`CompactPlayer`) is instantly pushed into a fixed-size `Mutex<Vec>` bucket (based on MMR) in **O(1)** time. Simultaneously, a metadata `Ticket` is pushed to a `crossbeam::SegQueue` (a lock-free concurrent queue).
* **Result:** The web server never loops or sorts data. It locks a specific bucket for nanoseconds, ensuring near-infinite ingestion scaling.

### 2. Thread-Safe State & The Proxy Swap (Double Buffering)
When worker threads evaluate matches, holding locks during computational sorting causes system-wide deadlocks and queue starvation.
* **Solution:** The worker thread identifies the required MMR window and attempts to acquire locks in **strictly ascending order** to mathematically prevent deadlocks. Once acquired, it uses `std::mem::take` to execute an **O(1) memory swap**, pulling the populated vectors into local thread memory and leaving empty vectors (proxies) behind. 
* **Result:** The locks are dropped instantly. The worker thread performs complex Ticktock sorting in total isolation, while new players stream uninterrupted into the fresh proxy vectors.

### 3. The Center-Out Ticktock Algorithm (Latency vs. Match Quality)
To balance speed and fairness without over-expanding search radii:
* **Solution:** The worker dynamically calculates an allowed MMR window based on the Anchor player's wait time (Time-Based Constraint Relaxation). Once the window is safely extracted to local memory, the engine runs a custom Breadth-First "Ticktock" extraction. It completely drains the exact MMR bucket first, then alternately pulls from the older adjacent edges (Layer 1, then Layer 2) until exactly 10 players are found. Leftovers are appended back to the live proxies.
* **Result:** Absolute maximum match quality is guaranteed by exhausting the closest MMR pools before expanding outward.

### 4. Team Partitioning
* **Solution:** Once 10 players are extracted, they are sorted by MMR and distributed into Team A and Team B using an alternating A-B-B-A "snake draft". This guarantees average MMR parity between the two teams.

## 🚀 How to Run

**1. Boot the Matchmaking Server (Rust)**
```bash
cargo run