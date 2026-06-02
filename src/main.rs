use axum::{
    extract::State,
    routing::post,
    Json, Router,
};
use crossbeam::queue::SegQueue;
use serde::Deserialize;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use uuid::Uuid;

// ==========================================
// 1. DATA STRUCTURES
// ==========================================

#[derive(Debug, Clone)]
pub struct CompactPlayer {
    pub id: Uuid,
    pub mmr: u16,
    pub join_time: Instant,
}

#[derive(Debug, Clone)]
pub struct Ticket {
    pub id: Uuid,
    pub bucket_index: usize,
    pub join_time: Instant,
}

// What the Python script sends us
#[derive(Deserialize)]
pub struct JoinRequest {
    pub id: Uuid,
    pub mmr: u16,
}

// ==========================================
// 2. THE CORE STATE
// ==========================================

pub struct MatchmakerState {
    pub buckets: [Mutex<Vec<CompactPlayer>>; 100],
    pub q_time: SegQueue<Ticket>,
    pub retry_queue: SegQueue<Ticket>,
}

impl MatchmakerState {
    pub fn new() -> Self {
        let buckets = std::array::from_fn(|_| Mutex::new(Vec::new()));
        Self {
            buckets,
            q_time: SegQueue::new(),
            retry_queue: SegQueue::new(),
        }
    }
    pub fn process_next_ticket(&self) {
        // 1. Pop from queue (checking retry_queue first, then main q_time)
        let ticket = if let Some(t) = self.retry_queue.pop() {
            t
        } else if let Some(t) = self.q_time.pop() {
            t
        } else {
            return; // Queue is empty
        };

        // 2. TTL Check (If waiting > 60 seconds, drop them)
        if ticket.join_time.elapsed().as_secs() > 60 {
            let mut bucket = self.buckets[ticket.bucket_index].lock().unwrap();
            bucket.retain(|p| p.id != ticket.id);
            // In a real game, you'd send a WebSocket message here: "Matchmaking Failed"
            return; 
        }

        // 3. Dynamic Window Calculation (Expand search radius based on wait time)
        let wait_secs = ticket.join_time.elapsed().as_secs();
        let expansion = if wait_secs > 30 { 3 } else if wait_secs > 10 { 2 } else { 1 };
        
        // Calculate safe array bounds (preventing < 0 or > 99)
        let start_idx = ticket.bucket_index.saturating_sub(expansion);
        let end_idx = (ticket.bucket_index + expansion).min(99);

        // 4. Safely Acquire Locks in STRICT ASCENDING ORDER to prevent deadlocks
        let mut locked_guards = Vec::new();
        let mut lock_success = true;

        for idx in start_idx..=end_idx {
            match self.buckets[idx].try_lock() {
                Ok(guard) => locked_guards.push(guard),
                Err(_) => {
                    lock_success = false;
                    break;
                }
            }
        }

        // Conflict! Another thread is using one of these buckets. 
        if !lock_success {
            // The locked_guards vector drops here, instantly releasing any locks we did get.
            self.retry_queue.push(ticket); 
            return;
        }

        // 5. Size Check
        let total_players: usize = locked_guards.iter().map(|b| b.len()).sum();
        if total_players < 10 {
            self.retry_queue.push(ticket);
            return;
        }

        // 6. THE PROXY SWAP (O(1) memory swap)
        // We pull the populated vectors into our local thread and leave empty ones behind.
        let mut local_pools: Vec<Vec<CompactPlayer>> = Vec::new();
        for mut guard in locked_guards {
            local_pools.push(std::mem::take(&mut *guard));
        }
        // INSTANT RELEASE: We manually drop the guards right now so the server can ingest new players.
        // We don't hold the locks while doing the Ticktock math!
        // Correctly dropping the locks! // (In Rust, variables drop when they go out of scope, but we illustrate the concept)

        // --- AT THIS POINT, THE THREAD IS WORKING ENTIRELY IN LOCAL MEMORY ---

        // 7. Extract Exactly 10 Players (The Ticktock)
        // For simplicity in this demo, we flatten and sort the extracted pool by MMR proximity to the anchor.
        // (A true ticktock algorithm manually plucks from indices, but sorting a tiny local array is equally blazing fast).
        
        let anchor_mmr = ticket.bucket_index * 10;
        let mut all_extracted: Vec<CompactPlayer> = local_pools.into_iter().flatten().collect();
        
        // Sort by how close they are to the anchor MMR
        all_extracted.sort_by_key(|p| (p.mmr as i32 - anchor_mmr as i32).abs());

        // Split into the 10 we need, and the leftovers
        let mut matched_players: Vec<CompactPlayer> = all_extracted.drain(0..10).collect();
        let leftovers = all_extracted;

        // 8. Return Leftovers to the Proxy Buckets
        for p in leftovers {
            let idx = (p.mmr as usize / 10).min(99);
            let mut bucket = self.buckets[idx].lock().unwrap();
            bucket.push(p);
        }

        // 9. Team Partitioning (Snake Draft A-B-B-A)
        matched_players.sort_by_key(|p| p.mmr); // Sort highest to lowest
        let mut team_a = Vec::new();
        let mut team_b = Vec::new();
        
        for (i, player) in matched_players.into_iter().enumerate() {
            // Snake draft logic
            if i % 4 == 0 || i % 4 == 3 { team_a.push(player); } 
            else { team_b.push(player); }
        }

        // BOOM! Match found.
        let avg_a: u16 = team_a.iter().map(|p| p.mmr).sum::<u16>() / 5;
        let avg_b: u16 = team_b.iter().map(|p| p.mmr).sum::<u16>() / 5;
        println!("🚀 MATCH FORMED! Team A Avg MMR: {} | Team B Avg MMR: {}", avg_a, avg_b);
    }
}

// ==========================================
// 3. INGESTION HANDLER (The API Endpoint)
// ==========================================

async fn join_queue(
    State(state): State<Arc<MatchmakerState>>,
    Json(payload): Json<JoinRequest>,
) -> &'static str {
    let now = Instant::now();

    // Calculate index: O(1). 
    // We use .min(99) to prevent a crash if a 1000+ MMR player joins (index out of bounds)
    let bucket_index = (payload.mmr as usize / 10).min(99);

    // 1. Lock only the specific bucket, push data, and instantly drop the lock
    {
        let mut bucket = state.buckets[bucket_index].lock().unwrap();
        bucket.push(CompactPlayer {
            id: payload.id,
            mmr: payload.mmr,
            join_time: now,
        });
    } // <- Lock is dropped right here automatically by Rust when it hits this bracket

    // 2. Push the lightweight ticket to the lock-free queue
    state.q_time.push(Ticket {
        id: payload.id,
        bucket_index,
        join_time: now,
    });

    "Player added to queue"
}

// ==========================================
// 4. MAIN FUNCTION (Booting the Server)
// ==========================================

#[tokio::main]
async fn main() {
    let state = Arc::new(MatchmakerState::new());

    println!("Eterna Matchmaker Engine Booted Successfully.");
    println!("Total Buckets initialized: {}", state.buckets.len());

    // --- NEW: SPAWN THE WORKER THREAD ---
    let worker_state = state.clone();
    tokio::spawn(async move {
        println!("⚙️ Worker Thread Started...");
        loop {
            worker_state.process_next_ticket();
            // A tiny 1-millisecond sleep prevents the thread from burning 100% CPU when the queue is empty
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    });
    // ------------------------------------

    let app = Router::new()
        .route("/join", post(join_queue))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await.unwrap();
    println!("Server listening on http://127.0.0.1:3000");
    
    axum::serve(listener, app).await.unwrap();
}