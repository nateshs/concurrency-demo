package concurrency;

import java.util.concurrent.locks.StampedLock;

/**
 * StampedLock — Evolution from ReadWriteLock
 *
 * PROBLEM WITH ReadWriteLock (which is two coordinated ReentrantLocks):
 * --------------------------------------------------------------------
 * writeLock() = one thread exclusive    (exactly like ReentrantLock)
 * readLock()  = N threads shared        (ReentrantLock + reader counter)
 *
 * But ReadWriteLock has WRITER STARVATION problem:
 *   100 threads reading continuously
 *   1 writer wants to write
 *   New readers keep arriving
 *   Writer keeps getting pushed back forever
 *   Even fair=true adds overhead
 *
 * STAMPED LOCK INSIGHT — OPTIMISTIC READING:
 * ------------------------------------------
 * What if readers don't take a lock at all?
 * Just read, then CHECK if a write happened during read
 *   If no write  → use the value, zero lock overhead (FAST PATH)
 *   If write     → retry with real read lock          (SLOW PATH)
 *
 * Same optimistic philosophy as:
 *   OT in Google Docs  — read, detect conflict, transform
 *   Database version columns — read, check version, retry if changed
 *   Git merge — apply, detect conflict, resolve
 *
 * STAMP — the key design:
 * -----------------------
 * Every lock acquisition returns a STAMP — a long integer
 * Stamp encodes ENTIRE lock state in one long:
 *
 *   Bits of stamp:
 *     bit 0..6   → reader count
 *     bit 7      → write lock flag
 *     bit 8..63  → version counter (increments on every write)
 *
 *   tryOptimisticRead() → returns current stamp (no lock acquired)
 *   validate(stamp)     → checks if version bits changed since stamp issued
 *                         true  = no write happened, read is safe
 *                         false = write happened, read may be stale
 *
 * This single long design is why StampedLock is faster than ReadWriteLock
 * No owner thread tracking, no hold count — just bit operations on a long
 *
 * CRITICAL TRADEOFF — NOT REENTRANT:
 * -----------------------------------
 * ReentrantLock/ReadWriteLock must track:
 *   Thread ownerThread  — which thread owns it
 *   int holdCount       — how many times same thread locked
 *
 * This tracking has overhead on every lock/unlock call
 *
 * StampedLock drops reentrancy for performance:
 *   No owner thread tracking
 *   No hold count
 *   Just the stamp
 *
 * CONSEQUENCE — same thread acquiring lock it already holds = DEADLOCK:
 *   ReentrantReadWriteLock — safe
 *     lock.readLock().lock();
 *     lock.readLock().lock(); // same thread, allowed, holdCount=2
 *
 *   StampedLock — DEADLOCK
 *     long s1 = lock.readLock();
 *     long s2 = lock.readLock(); // same thread, DEADLOCK forever
 *
 * Always document StampedLock usage — most common production bug
 *
 * THREE MODES:
 * ------------
 *   writeLock()          → exclusive, blocks ALL readers and writers
 *   readLock()           → shared, multiple readers, blocks writers
 *   tryOptimisticRead()  → NO lock, just stamp, validate after read
 *
 * LOCK UPGRADE — why ReadWriteLock cannot do it:
 * -----------------------------------------------
 * Thread A holds readLock
 * Thread B holds readLock
 * Thread A wants to upgrade to writeLock → waits for Thread B
 * Thread B wants to upgrade to writeLock → waits for Thread A
 * DEADLOCK — mathematically impossible to allow two threads to upgrade
 *
 * ReadWriteLock also tracks reader COUNT not reader IDENTITY
 * Knows 3 readers active, does NOT know which threads they are
 * Cannot check "are you the only reader" — cannot atomically convert
 *
 * StampedLock tryConvertToWriteLock() succeeds ONLY when:
 *   Case 1: You hold readLock AND you are the only reader
 *   Case 2: You hold optimistic stamp AND no readers or writers active
 *   Case 3: You already hold writeLock → no op, same stamp returned
 *   Any other case → returns 0, you fall back to explicit writeLock()
 *
 * PROGRESSION OF LOCKS:
 * ---------------------
 *   ReentrantLock
 *     → one thread exclusive
 *
 *   ReadWriteLock = two coordinated ReentrantLocks
 *     → writeLock() = one thread exclusive    (= ReentrantLock)
 *     → readLock()  = N threads shared        (= ReentrantLock + counter)
 *
 *   StampedLock
 *     → same as ReadWriteLock + optimistic read
 *     → drops reentrancy for performance
 *     → entire state in one long
 */
public class StampedLockDemo {

    private String value = "initial";

    /*
     * StampedLock — not reentrant, not fair
     * single long encodes all state — reader count, write flag, version
     */
    private final StampedLock lock = new StampedLock();

    /*
     * WRITE — exclusive access
     * Blocks ALL readers (pessimistic and optimistic) and writers
     * Returns stamp — must pass back to unlock
     * Wrong stamp = IllegalMonitorStateException
     *
     * Always unlock in finally — leaked write lock
     * permanently blocks entire lock forever
     */
    public void write(String newValue) {
        long stamp = lock.writeLock();
        try {
            System.out.println(Thread.currentThread().getName()
                    + " WRITE start  value=" + newValue);
            Thread.sleep(100); // simulate write time
            value = newValue;
            System.out.println(Thread.currentThread().getName()
                    + " WRITE done   value=" + value);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            /*
             * unlockWrite(stamp) — validates stamp before releasing
             * version counter incremented — all outstanding optimistic
             * stamps are now invalidated, readers must retry
             */
            lock.unlockWrite(stamp);
        }
    }

    /*
     * PESSIMISTIC READ — same as ReadWriteLock readLock()
     * Multiple readers concurrently
     * Writers blocked until all readers done
     *
     * Use when:
     *   optimistic read fails repeatedly (high write contention)
     *   read operation is long — optimistic retry too expensive
     */
    public String pessimisticRead() {
        long stamp = lock.readLock();
        try {
            System.out.println(Thread.currentThread().getName()
                    + " PESSIMISTIC READ value=" + value);
            return value;
        } finally {
            /*
             * Always unlock in finally
             * Leaked read lock blocks ALL future writers forever
             */
            lock.unlockRead(stamp);
        }
    }

    /*
     * OPTIMISTIC READ — the key innovation of StampedLock
     *
     * FAST PATH (no write contention):
     *   tryOptimisticRead() → get stamp, NO lock acquired
     *   read value          → writer could change this RIGHT NOW, that is ok
     *   validate(stamp)     → version bits unchanged? read is safe, return value
     *   zero lock overhead  → just two long operations
     *
     * SLOW PATH (write happened during read):
     *   validate(stamp)     → version bits changed, read may be stale
     *   fall back to pessimistic readLock()
     *   in read heavy systems this fallback is rare
     *
     * WHY THIS IS FAST:
     *   No CAS operation
     *   No thread tracking
     *   No contention on lock object
     *   Just read a long, compare a long
     *   CPU cache friendly — single long fits in cache line
     */
    public String optimisticRead() {
        /*
         * Step 1 — get stamp WITHOUT acquiring any lock
         * Returns current version encoded in long
         * Writers and readers run freely right now
         */
        long stamp = lock.tryOptimisticRead();

        /*
         * Step 2 — read value WITHOUT holding any lock
         * Writer could change value RIGHT NOW while we are here
         * That is acceptable — validate() will detect it
         *
         * WARNING — for multiple fields, read ALL fields before validate()
         *   String name = this.name;   // read all fields first
         *   int age = this.age;        // before ANY validate()
         *   if (lock.validate(stamp))  // then validate once
         * Validating between field reads creates inconsistent snapshots
         */
        String current = value;

        /*
         * Step 3 — validate stamp
         * Has version counter changed since tryOptimisticRead()?
         *   true  → no write happened, our read is consistent, use it
         *   false → write happened during our read, current may be stale
         */
        if (lock.validate(stamp)) {
            System.out.println(Thread.currentThread().getName()
                    + " OPTIMISTIC READ success (fast path) value=" + current);
            return current;
        }

        /*
         * Step 4 — optimistic read failed, fall back to pessimistic
         * Acquire real read lock, block writer, read again
         * This is the slow path — only when write contention is high
         */
        System.out.println(Thread.currentThread().getName()
                + " OPTIMISTIC READ failed — falling back to pessimistic read");
        return pessimisticRead();
    }

    /*
     * LOCK CONVERSION — read to write upgrade
     *
     * Pattern:
     *   Start with cheap read to check if update needed
     *   If no update needed → release read, done (saved expensive write lock)
     *   If update needed    → try atomic upgrade to write
     *
     * tryConvertToWriteLock(stamp) succeeds ONLY when:
     *   You are the sole reader (readerCount == 1)
     *   OR you hold optimistic stamp and no contention
     *   OR you already hold write lock
     *
     * Returns new write stamp on success
     * Returns 0 on failure — you must release read and acquire write explicitly
     *
     * CRITICAL — update stamp variable on successful upgrade:
     *   stamp = writeStamp  ← use new stamp for unlock
     *   lock.unlock(stamp)  ← unlock() works for both read and write stamps
     */
    public void conditionalWrite(String newValue) {
        long stamp = lock.readLock(); // start cheap — read lock
        try {
            if (value.equals(newValue)) {
                System.out.println(Thread.currentThread().getName()
                        + " CONDITIONAL WRITE skipped — value unchanged");
                return; // no update needed, finally releases read lock
            }

            /*
             * Value needs update — attempt atomic upgrade
             * Succeeds only if we are sole reader
             */
            long writeStamp = lock.tryConvertToWriteLock(stamp);

            if (writeStamp != 0) {
                /*
                 * Upgrade succeeded — we were sole reader
                 * Atomically converted without releasing read lock
                 * No window for another writer to sneak in
                 */
                stamp = writeStamp; // CRITICAL — update stamp for unlock
                System.out.println(Thread.currentThread().getName()
                        + " CONDITIONAL WRITE upgraded read → write");
                value = newValue;
            } else {
                /*
                 * Upgrade failed — other readers exist
                 * Must release read lock first
                 * Then acquire write lock explicitly — waits for all readers
                 */
                lock.unlockRead(stamp);
                stamp = lock.writeLock(); // wait for all readers to finish
                System.out.println(Thread.currentThread().getName()
                        + " CONDITIONAL WRITE explicit write lock acquired");
                value = newValue;
            }
        } finally {
            /*
             * lock.unlock(stamp) — works for both read and write stamps
             * Determines correct unlock from stamp bits automatically
             */
            lock.unlock(stamp);
        }
    }

    public static void main(String[] args) throws InterruptedException {
        StampedLockDemo demo = new StampedLockDemo();

        // seed
        demo.write("Natesh");

        /*
         * DEMO 1 — optimistic reads with no writer
         * All hit fast path — zero lock overhead
         * Validate succeeds every time, version unchanged
         */
        System.out.println("\n--- DEMO 1: Optimistic reads, no contention ---");
        Thread[] readers = new Thread[5];
        for (int i = 0; i < 5; i++) {
            readers[i] = new Thread(demo::optimisticRead, "Reader-" + (i + 1));
        }
        for (Thread r : readers) r.start();
        for (Thread r : readers) r.join();

        /*
         * DEMO 2 — optimistic read with concurrent writer
         * Writer increments version counter
         * Reader validate() returns false — version changed
         * Reader falls back to pessimistic read
         */
        System.out.println("\n--- DEMO 2: Optimistic read with concurrent writer ---");
        Thread writer = new Thread(() -> demo.write("Natesh Updated"), "Writer-1");
        Thread reader = new Thread(demo::optimisticRead, "Reader-6");
        writer.start(); reader.start();
        writer.join();  reader.join();

        /*
         * DEMO 3 — conditional write with lock upgrade
         * Starts as read, upgrades to write if value changed
         */
        System.out.println("\n--- DEMO 3: Conditional write with upgrade ---");
        Thread upgrader = new Thread(
                () -> demo.conditionalWrite("Natesh Final"), "Upgrader-1");
        upgrader.start();
        upgrader.join();

        /*
         * DEMO 4 — show reentrancy danger
         * Commented out — would cause DEADLOCK
         *
         * long s1 = lock.readLock();
         * long s2 = lock.readLock(); // same thread, DEADLOCK
         *
         * With ReentrantReadWriteLock this would work fine
         * StampedLock has no owner tracking — blocks forever
         */
        System.out.println("\n--- DEMO 4: Reentrancy danger (commented, would deadlock) ---");
        System.out.println("StampedLock is NOT reentrant — never acquire same lock twice on same thread");
    }
}