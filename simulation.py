import asyncio
import aiohttp
import random
import time
import uuid

# ==========================================
# CONFIGURATION
# ==========================================
TOTAL_PLAYERS = 10000        # How many players to simulate
CONCURRENT_BATCHES = 500     # How many requests to send at the exact same time
URL = "http://127.0.0.1:3000/join"

async def send_player_request(session, player_id, mmr):
    """Sends a single async POST request to the Rust server."""
    payload = {
        "id": str(player_id),
        "mmr": mmr
    }
    
    try:
        # Send the request and wait for the response (non-blocking)
        async with session.post(URL, json=payload) as response:
            return await response.text()
    except Exception as e:
        return f"Failed: {e}"

async def run_simulation():
    """Generates players and blasts them at the server concurrently."""
    print(f"🚀 Starting Eterna Matchmaker Stress Test")
    print(f"Target: {URL}")
    print(f"Payload: {TOTAL_PLAYERS} Players\n")

    start_time = time.time()
    
    # We use aiohttp.ClientSession to keep the connection pool open and fast
    async with aiohttp.ClientSession() as session:
        tasks = []
        
        for i in range(TOTAL_PLAYERS):
            player_id = uuid.uuid4()
            
            # Using a normal distribution (bell curve) for realistic MMR (Mean: 500, Std Dev: 150)
            # We clamp the MMR between 0 and 999 to fit our 100 buckets safely
            mmr = max(0, min(999, int(random.gauss(500, 150))))
            
            # Create a task but don't run it yet
            task = asyncio.ensure_future(send_player_request(session, player_id, mmr))
            tasks.append(task)
            
            # If we hit our batch limit, execute them all at once!
            if len(tasks) >= CONCURRENT_BATCHES:
                await asyncio.gather(*tasks)
                tasks = [] # Reset for the next batch
                
        # Catch any remaining tasks in the final batch
        if tasks:
            await asyncio.gather(*tasks)

    end_time = time.time()
    duration = end_time - start_time
    
    print(f"✅ Simulation Complete!")
    print(f"Sent {TOTAL_PLAYERS} requests in {duration:.2f} seconds.")
    print(f"Throughput: {TOTAL_PLAYERS / duration:.0f} requests/second.")

if __name__ == "__main__":
    # Windows requires this specific policy for asyncio sometimes
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(run_simulation())