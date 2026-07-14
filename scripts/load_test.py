import asyncio
import aiohttp
import time
import uuid
import random

TARGET_URL = "http://localhost:3000/events"
TOTAL_REQUESTS = 5000
CONCURRENCY_LIMIT = 200 # Limits simultaneous TCP sockets to prevent OS descriptor exhaustion

EVENT_TYPES = ["click", "impression", "purchase", "page_view", "heart_beat", "system_error"]

async def send_event(session, semaphore, index):
    event_data = {
        "eventId": str(uuid.uuid4()),
        "userId": f"usr_{random.randint(1000, 9999)}",
        "eventType": random.choice(EVENT_TYPES),
        "timestamp": int(time.time() * 1000),
        "payload": {
            "page_path": f"/products/{random.randint(1, 100)}",
            "session_id": str(uuid.uuid4())[:8],
            "client_duration_ms": random.randint(10, 2000)
        },
        "metadata": {
            "sdkVersion": "python-load-tester-v1.0"
            # clientIp will be injected by NestJS
        }
    }

    async with semaphore:
        try:
            async with session.post(TARGET_URL, json=event_data, timeout=10) as response:
                status = response.status
                # We expect 202 Accepted
                if status == 202:
                    return True, status
                else:
                    return False, status
        except Exception as e:
            return False, str(e)

async def main():
    print(f"Starting load test: sending {TOTAL_REQUESTS} events to {TARGET_URL}...")
    print(f"Concurrency limit: {CONCURRENCY_LIMIT}")

    semaphore = asyncio.Semaphore(CONCURRENCY_LIMIT)
    
    start_time = time.time()
    
    async with aiohttp.ClientSession() as session:
        tasks = [send_event(session, semaphore, i) for i in range(TOTAL_REQUESTS)]
        results = await asyncio.gather(*tasks)

    elapsed_time = time.time() - start_time
    
    success_count = sum(1 for success, _ in results if success)
    fail_count = TOTAL_REQUESTS - success_count
    
    # Analyze status codes / errors
    error_summary = {}
    for success, detail in results:
        if not success:
            error_summary[detail] = error_summary.get(detail, 0) + 1

    print("\n--- Load Test Results ---")
    print(f"Total Events Sent:   {TOTAL_REQUESTS}")
    print(f"Successful (202):    {success_count}")
    print(f"Failed:              {fail_count}")
    print(f"Total Time Elapsed:  {elapsed_time:.2f} seconds")
    print(f"Throughput Rate:     {TOTAL_REQUESTS / elapsed_time:.2f} req/sec")
    
    if fail_count > 0:
        print(f"Error Details:       {error_summary}")
    print("-------------------------")

if __name__ == "__main__":
    # Standard Python async bootstrap
    asyncio.run(main())
