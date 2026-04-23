package concurrency;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * StripedReadWriteCache — Production grade cache with stripe locking
 *
 * PROBLEM WITH SINGLE LOCK:
 * -------------------------
 * A single ReadWriteLock on entire cache means:
 *   - Thread editing "user:1"  blocks Thread editing "user:999"
 *   - Completely unrelated keys contend on same lock
 *   - Throughput collapses under concurrent load
 *
 * SOLUTION — STRIPE LOCKING:
 * --------------------------
 * Instead of one lock, maintain an array of N locks (stripes)
 * Each key maps to a stripe via hash
 * Threads on different stripes run FULLY CONCURRENTLY
 * Threads on same stripe contend — but only when truly necessary
 *
 * VISUAL:
 *   key "user:1"   → hash % 16 = 3  → locks[3]
 *   key "user:2"   → hash % 16 = 7  → locks[7]  ← no contention with user:1
 *   key "user:17"  → hash % 16 = 3  → locks[3]  ← contends with user:1 (false contention)
 *
 * READ WRITE LOCK RULES:
 * ----------------------
 *   Read  + Read  = ALLOWED    — multiple readers concurrently, no data change
 *   Read  + Write = NOT ALLOWED — writer waits for all readers to finish
 *   Write + Write = NOT ALLOWED — one writer at a time, exclusive access
 *
 * STRIPE COUNT TRADEOFF:
 * ----------------------
 *   More stripes → less contention → more memory
 *   Fewer stripes → more contention → less memory
 *   16 or 32 is production sweet spot
 *   ConcurrentHashMap uses 16 by default internally
 */
public class ReadWriteLockWithDemo {

    private static final int STRIPE_COUNT = 16;

    private final Map<String, String> store = new HashMap<>();

    /*
     * Array of ReadWriteLocks — one per stripe
     * Each stripe independently allows:
     *   - Multiple concurrent readers
     *   - One exclusive writer
     *
     * Initialized eagerly — all 16 locks ready at startup
     */
    private final ReadWriteLock[] stripes = new ReadWriteLock[STRIPE_COUNT];

    public ReadWriteLockWithDemo() {
        for (int i = 0; i < STRIPE_COUNT; i++) {
            /*
             * ReentrantReadWriteLock(false) — unfair mode (default)
             *   - Higher throughput
             *   - A thread releasing lock can reacquire immediately
             *   - Risk: writer starvation if readers keep arriving
             *
             * ReentrantReadWriteLock(true) — fair mode
             *   - FIFO ordering, no starvation
             *   - Lower throughput due to ordering overhead
             *   - Use for financial systems, task queues
             */
            stripes[i] = new ReentrantReadWriteLock(false);
        }
    }

    /*
     * Map key to stripe index
     *
     * Math.abs() — hashCode() can return negative, array index cannot be negative
     * % STRIPE_COUNT — keep within array bounds 0..15
     *
     * WARNING — false contention:
     *   "user:1"  and "user:17" may hash to same stripe
     *   They are unrelated but share a lock
     *   More stripes = lower probability of false contention
     *   Cannot be fully eliminated with hash based striping
     */
    private ReadWriteLock getStripe(String key) {
        return stripes[Math.abs(key.hashCode() % STRIPE_COUNT)];
    }

    /*
     * READ — multiple threads can read same stripe concurrently
     *
     * readLock().lock() — increments reader count on this stripe
     * Other readers: allowed in immediately
     * Writers: blocked until reader count drops to zero
     *
     * tryLock(timeout) used instead of lock() — production safe
     * lock() blocks forever, dangerous in high load systems
     * If lock not acquired in 500ms, fail fast — caller retries or falls back
     */
    public String read(String key) throws InterruptedException {
        ReadWriteLock stripe = getStripe(key);

        /*
         * tryLock with timeout — non blocking with deadline
         * Prevents thread pileup if a writer holds lock too long
         */
        if (stripe.readLock().tryLock(500, TimeUnit.MILLISECONDS)) {
            try {
                System.out.println(Thread.currentThread().getName()
                        + " READ  key=" + key
                        + " stripe=" + (Math.abs(key.hashCode() % STRIPE_COUNT)));
                return store.get(key);
            } finally {
                /*
                 * ALWAYS unlock in finally
                 * If exception thrown inside try, lock must still be released
                 * Leaked read lock blocks ALL future writers on this stripe forever
                 */
                stripe.readLock().unlock();
            }
        } else {
            // could not acquire read lock in time
            // caller decides — retry, fallback, throw exception
            System.out.println(Thread.currentThread().getName()
                    + " READ  TIMEOUT key=" + key);
            return null;
        }
    }

    /*
     * WRITE — exclusive access on this stripe
     *
     * writeLock().lock() — blocks until:
     *   - All current readers on this stripe finish
     *   - Any current writer on this stripe finishes
     *
     * Only ONE writer at a time per stripe
     * All other threads (readers AND writers) on same stripe wait
     * Threads on DIFFERENT stripes unaffected — run freely
     */
    public void write(String key, String value) throws InterruptedException {
        ReadWriteLock stripe = getStripe(key);

        if (stripe.writeLock().tryLock(500, TimeUnit.MILLISECONDS)) {
            try {
                System.out.println(Thread.currentThread().getName()
                        + " WRITE key=" + key
                        + " value=" + value
                        + " stripe=" + (Math.abs(key.hashCode() % STRIPE_COUNT)));
                store.put(key, value);
            } finally {
                /*
                 * ALWAYS unlock write lock in finally
                 * Leaked write lock = entire stripe permanently blocked
                 * No reader or writer can ever proceed on this stripe
                 */
                stripe.writeLock().unlock();
            }
        } else {
            System.out.println(Thread.currentThread().getName()
                    + " WRITE TIMEOUT key=" + key);
        }
    }

    /*
     * SNAPSHOT — read entire cache atomically
     *
     * Must acquire ALL stripes to guarantee consistent view
     * If you only lock some stripes, concurrent writes on unlocked stripes
     * can sneak in — snapshot is inconsistent
     *
     * CRITICAL — acquire all stripes in FIXED ORDER (0..15)
     * If Thread A locks stripe 3 then stripe 7
     * and Thread B locks stripe 7 then stripe 3
     * → DEADLOCK
     * Fixed order eliminates circular dependency
     *
     * Release in REVERSE ORDER — good practice, mirrors acquisition
     */
    public Map<String, String> snapshot() throws InterruptedException {
        // acquire all read locks in fixed order
        for (int i = 0; i < STRIPE_COUNT; i++) {
            stripes[i].readLock().lock();
        }
        try {
            System.out.println(Thread.currentThread().getName()
                    + " SNAPSHOT acquired all " + STRIPE_COUNT + " stripes");
            return new HashMap<>(store); // return copy, not live reference
        } finally {
            // release in reverse order
            for (int i = STRIPE_COUNT - 1; i >= 0; i--) {
                stripes[i].readLock().unlock();
            }
        }
    }

    public static void main(String[] args) throws InterruptedException {
        ReadWriteLockWithDemo cache = new ReadWriteLockWithDemo();

        // seed data
        cache.write("user:1", "Natesh");
        cache.write("user:2", "Amol");
        cache.write("user:3", "Priya");

        /*
         * DEMO 1 — concurrent reads on different stripes
         * All run fully concurrently — no contention
         */
        System.out.println("\n--- DEMO 1: Concurrent reads, different stripes ---");
        Thread r1 = new Thread(() -> {
            try { cache.read("user:1"); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }, "Reader-1");

        Thread r2 = new Thread(() -> {
            try { cache.read("user:2"); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }, "Reader-2");

        r1.start(); r2.start();
        r1.join();  r2.join();

        /*
         * DEMO 2 — writer blocks readers on SAME stripe
         * Writer on user:1 blocks Reader on user:1
         * Reader on user:2 (different stripe) unaffected
         */
        System.out.println("\n--- DEMO 2: Writer blocks readers on same stripe ---");
        Thread writer = new Thread(() -> {
            try {
                cache.write("user:1", "Natesh Updated");
            } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }, "Writer-1");

        Thread reader = new Thread(() -> {
            try {
                cache.read("user:1"); // same stripe as writer — waits
            } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }, "Reader-3");

        Thread unaffectedReader = new Thread(() -> {
            try {
                cache.read("user:2"); // different stripe — runs freely
            } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }, "Reader-4");

        writer.start(); reader.start(); unaffectedReader.start();
        writer.join();  reader.join();  unaffectedReader.join();

        /*
         * DEMO 3 — snapshot acquires all stripes
         * All writes block during snapshot
         */
        System.out.println("\n--- DEMO 3: Snapshot ---");
        Map<String, String> snap = cache.snapshot();
        System.out.println("Snapshot: " + snap);
    }
}
