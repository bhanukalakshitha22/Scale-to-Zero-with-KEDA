# import redis, json, time, os

# r = redis.Redis(host="redis-master", port=6379)
# IDLE_LIMIT = 60

# print("Worker started")
# last_job = time.time()

# while True:
#     result = r.blpop("jobs", timeout=10)
#     if result:
#         _, raw = result
#         job = json.loads(raw)
#         print(f"Processing job: {job}")
#         time.sleep(2)
#         print(f"Done: {job}")
#         last_job = time.time()
#     else:
#         idle = time.time() - last_job
#         print(f"Idle for {int(idle)}s")
#         if idle > IDLE_LIMIT:
#             print("Idle timeout - exiting")
#             break


import redis, json, time, os
import psycopg2
from psycopg2.extras import Json

# ── CONNECTIONS ──────────────────────────────────────────
r = redis.Redis(
    host=os.environ.get("REDIS_HOST", "localhost"),
    port=6379
)

def get_db():
    return psycopg2.connect(
        host=os.environ.get("DB_HOST",     "35.239.103.10"),
        port=int(os.environ.get("DB_PORT", "5432")),
        database=os.environ.get("DB_NAME", "agentdb"),
        user=os.environ.get("DB_USER",     "postgres"),
        password=os.environ.get("DB_PASSWORD")
    )

IDLE_LIMIT = 60
REDIS_KEY  = "worker:state"
SESSION_ID = "default-session"

# ── SAVE STATE ───────────────────────────────────────────
def save_state(state):
    # Layer 1 — Redis (fast)
    r.set(REDIS_KEY, json.dumps(state))
    print("✓ Saved to Redis")

    # Layer 2 — GCP PostgreSQL (permanent)
    try:
        conn = get_db()
        cur  = conn.cursor()
        cur.execute("""
            INSERT INTO agent_state
                (session_id, job_count, conversation, task_progress, last_active)
            VALUES
                (%s, %s, %s, %s, NOW())
            ON CONFLICT (session_id) DO UPDATE SET
                job_count     = EXCLUDED.job_count,
                conversation  = EXCLUDED.conversation,
                task_progress = EXCLUDED.task_progress,
                last_active   = NOW()
        """, (
            SESSION_ID,
            state["job_count"],
            Json(state.get("conversation", [])),
            Json(state.get("task_progress", {}))
        ))
        conn.commit()
        conn.close()
        print(f"✓ Saved to GCP PostgreSQL — total jobs: {state['job_count']}")
    except Exception as e:
        print(f"✗ GCP save failed: {e}")

# ── LOAD STATE ───────────────────────────────────────────
def load_state():
    # Try Redis first — fast path
    raw = r.get(REDIS_KEY)
    if raw:
        state = json.loads(raw)
        print(f"✓ Restored from Redis — {state['job_count']} previous jobs")
        return state

    # Redis empty — fall back to GCP PostgreSQL
    print("Redis empty — checking GCP PostgreSQL...")
    try:
        conn = get_db()
        cur  = conn.cursor()
        cur.execute("""
            SELECT job_count, conversation, task_progress
            FROM   agent_state
            WHERE  session_id = %s
        """, (SESSION_ID,))
        row = cur.fetchone()
        conn.close()

        if row:
            state = {
                "job_count":     row[0],
                "conversation":  row[1],
                "task_progress": row[2]
            }
            # warm Redis back up
            r.set(REDIS_KEY, json.dumps(state))
            print(f"✓ Restored from GCP PostgreSQL — {state['job_count']} previous jobs")
            return state
        else:
            print("No previous state — starting fresh")
            return {"job_count": 0, "conversation": [], "task_progress": {}}

    except Exception as e:
        print(f"✗ GCP load failed: {e} — starting fresh")
        return {"job_count": 0, "conversation": [], "task_progress": {}}

# ── PROCESS JOB ──────────────────────────────────────────
def process(job, state):
    state["job_count"] += 1
    state["conversation"].append({
        "job":       job,
        "processed": time.strftime("%Y-%m-%d %H:%M:%S"),
        "number":    state["job_count"]
    })
    state["task_progress"] = {
        "last_job": job,
        "status":   "active",
        "updated":  time.strftime("%Y-%m-%d %H:%M:%S")
    }
    print(f"Job #{state['job_count']}: {job}")
    return state

# ── MAIN LOOP ─────────────────────────────────────────────
print("=" * 40)
print("Worker waking up...")
state    = load_state()
last_job = time.time()

while True:
    result = r.blpop("jobs", timeout=10)
    if result:
        _, raw  = result
        job     = json.loads(raw)
        state   = process(job, state)
        save_state(state)
        last_job = time.time()
    else:
        idle = time.time() - last_job
        print(f"Idle for {int(idle)}s")
        if idle > IDLE_LIMIT:
            print("Hibernating — saving final state...")
            save_state(state)
            break

print("Worker hibernated.")
print("=" * 40)