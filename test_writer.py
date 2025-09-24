import asyncio
from datetime import datetime
import random
import uuid
import string

FILE_PATH = "app.log"

def generate_mock_log_line():
    # Different log levels
    levels = ["INFO", "WARN", "ERROR", "DEBUG"]
    level = random.choice(levels)

    # Different log patterns
    patterns = [
        f"{datetime.now().isoformat()} [{level}] Request {uuid.uuid4()} - Processing user data",
        f"{datetime.now().isoformat()} [{level}] Database query {uuid.uuid4()} completed in {random.randint(1, 1000)}ms",
        f"{datetime.now().isoformat()} [{level}] API call {uuid.uuid4()} - Status: {random.choice([200, 404, 500])}",
        f"{datetime.now().isoformat()} [{level}] User {uuid.uuid4()} logged in from {random.choice(['192.168.1.1', '10.0.0.1', '172.16.0.1'])}",
        f"{datetime.now().isoformat()} [{level}] Error {uuid.uuid4()} - {''.join(random.choices(string.ascii_letters, k=20))}",
    ]

    return random.choice(patterns)

async def write_lines(FILE_PATH, count=5):
    for _ in range(count):
        log_line = generate_mock_log_line() + "\n"
        with open(FILE_PATH, "a") as f:
            f.write(log_line)
            f.flush()
        await asyncio.sleep(0.1)  # delay between writes
        
async def log_writer(file_path, sleep_interval=5):
    while True:
        try:
            await write_lines(file_path, count=5)
            print("finished writing lines")
            await asyncio.sleep(sleep_interval) # in seconds
        except asyncio.CancelledError:
            print("Log writer worker cancelled")
            break
        except Exception as e:
            print(f"Unknonw error occured: {e}")
            break
        
        
async def main():
    worker_task = asyncio.create_task(log_writer(file_path=FILE_PATH, sleep_interval=5))
    
    try:
        await worker_task
    except KeyboardInterrupt:
        print("Shutting down")
        worker_task.cancel()
        try:
            await worker_task
        except asyncio.CancelledError:
            pass
        
if __name__ == "__main__":
    asyncio.run(main())
        
        