# Notification Queue System (At-Least-Once Delivery)

## 1. Problem Statement

Design a notification system that ensures messages are delivered at
least once. No message should be lost, though duplicates are acceptable.

------------------------------------------------------------------------

## 2. Functional Requirements

-   Send notification
-   Queue messages
-   Deliver notifications
-   Retry failed messages
-   Store status

------------------------------------------------------------------------

## 3. Non-Functional Requirements

-   High reliability
-   Scalability
-   Fault tolerance
-   Moderate latency

------------------------------------------------------------------------

## 4. High-Level Design

Components: - API Service - Queue Service - Worker Service - Retry
Service - Sharded Database

Flow: Client → API → Queue → Worker → Delivery\
Failure → Retry Queue → Worker

------------------------------------------------------------------------

## 5. Database Design

  Field         Type
  ------------- --------
  id            int
  user_id       int
  message       string
  status        string
  retry_count   int

  : Notifications

Sharding: user_id % N

------------------------------------------------------------------------

## 6. APIs

POST /sendNotification

{ "user_id": 101, "message": "Hello" }

------------------------------------------------------------------------

## 7. Low-Level Design

Steps: 1. Store message in DB 2. Push to queue 3. Worker processes 4.
Retry on failure

------------------------------------------------------------------------

## 8. Scalability

-   Load balancing
-   Parallel workers
-   Queue partitioning
-   DB sharding

------------------------------------------------------------------------

## 9. At-Least-Once Delivery

-   Retry until success
-   No deletion before delivery
-   Duplicates allowed

------------------------------------------------------------------------

## 10. Python Implementation

``` python
import random
import time

db_shards = {0: [], 1: []}
main_queue = []
retry_queue = []

def get_shard(user_id):
    return user_id % 2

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

def worker():
    if not main_queue:
        return
    task = main_queue.pop(0)
    success = random.choice([True, False])
    if success:
        task["status"] = "delivered"
    else:
        task["status"] = "failed"
        retry_queue.append(task)

def retry_worker():
    if not retry_queue:
        return
    task = retry_queue.pop(0)
    task["retry_count"] += 1
    main_queue.append(task)

send_notification(1, "Hello User 1")
send_notification(2, "Hello User 2")

for _ in range(10):
    worker()
    retry_worker()
    time.sleep(1)
```

------------------------------------------------------------------------

## 11. Architecture Diagram

Client → API → Queue → Worker\
Failure → Retry Queue → Worker

------------------------------------------------------------------------

## 12. Sequence Flow

User → API → DB → Queue → Worker\
Success → Done\
Failure → Retry → Worker

------------------------------------------------------------------------

## 13. Justification

-   Queue improves scalability
-   Retry ensures reliability
-   Sharding improves performance

Trade-offs: - Duplicate messages - Increased system complexity

------------------------------------------------------------------------

## 14. Conclusion

This system ensures reliable notification delivery using retry
mechanisms and distributed architecture.
