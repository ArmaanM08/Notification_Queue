import random
import time

# Simulated Database (Sharded)
db_shards = {
    0: [],
    1: []
}

# Queue
main_queue = []
retry_queue = []

# Sharding Function
def get_shard(user_id):
    return user_id % 2


# API Service
def send_notification(user_id, message):
    shard = get_shard(user_id)

    data = {
        "id": len(db_shards[shard]) + 1,
        "user_id": user_id,
        "message": message,
        "status": "pending",
        "retry_count": 0
    }

    db_shards[shard].append(data)
    main_queue.append(data)

    print(f"Notification queued for user {user_id}")


# Worker Service
def worker():
    if not main_queue:
        return

    task = main_queue.pop(0)

    success = random.choice([True, False])  # simulate failure

    if success:
        task["status"] = "delivered"
        print(f"Delivered: {task['message']} to user {task['user_id']}")
    else:
        task["status"] = "failed"
        retry_queue.append(task)
        print(f"Failed → sent to retry queue")


# Retry Service
def retry_worker():
    if not retry_queue:
        return

    task = retry_queue.pop(0)
    task["retry_count"] += 1

    print(f"Retrying ({task['retry_count']})...")

    main_queue.append(task)


# Simulation
send_notification(1, "Hello User 1")
send_notification(2, "Hello User 2")

for _ in range(10):
    worker()
    retry_worker()
    time.sleep(1)
