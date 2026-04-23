package concurrency;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

public class DeadlockPreventionUsingReentrantLocks {

    private ReentrantLock lockA = new ReentrantLock();
    private ReentrantLock lockB = new ReentrantLock();

    /*
     * Transfer method with deadlock prevention using tryLock + exponential backoff
     *
     * Problem with lock():
     *   lock() blocks forever — if Thread1 holds lockA and wants lockB
     *   and Thread2 holds lockB and wants lockA, both wait forever = DEADLOCK
     *
     * Solution — tryLock(timeout):
     *   Instead of blocking forever, wait for a limited time.
     *   If timeout expires, release what you hold and retry.
     *   This breaks the circular dependency that causes deadlock.
     *
     * Why release lockA if lockB fails?
     *   If we hold lockA and just wait for lockB, we are back to deadlock.
     *   Releasing lockA gives Thread2 a chance to acquire it and make progress.
     *
     * Why exponential backoff?
     *   Without backoff, both threads retry at the same time, fail at the same
     *   time, retry again — forever. This is LIVELOCK — threads are active but
     *   making no progress. Increasing wait time breaks the symmetry.
     *
     * Why max retries?
     *   Retrying forever is not production safe. Fail fast after N attempts
     *   and let the caller decide — throw exception, alert, fallback logic.
     *
     * Pattern:
     *   attempt 1 → wait 50ms
     *   attempt 2 → wait 100ms
     *   attempt 3 → wait 150ms
     *   attempt 4 → give up, return false
     */
    public boolean transfer(String thread) throws InterruptedException {
        int maxRetries = 3;
        int attempt = 0;

        while (attempt < maxRetries) {

            // try to acquire lockA, wait up to 50ms before giving up
            if (lockA.tryLock(50, TimeUnit.MILLISECONDS)) {
                try {
                    // got lockA, now try to acquire lockB
                    // wait up to 50ms before giving up
                    if (lockB.tryLock(50, TimeUnit.MILLISECONDS)) {
                        try {
                            // got both locks — safe to do work
                            System.out.println(thread + " transferring");
                            return true;
                        } finally {
                            // always release lockB first (reverse order of acquisition)
                            lockB.unlock();
                        }
                    }
                    // lockB timed out — lockA will be released in finally below
                    // DO NOT just sit and wait — that brings back deadlock risk
                } finally {
                    // always release lockA whether lockB succeeded or failed
                    // this is the key move — dont hold lockA while retrying
                    lockA.unlock();
                }
            }

            // either lockA or lockB timed out
            // increment attempt and back off before retrying
            attempt++;
            System.out.println(thread + " attempt " + attempt + " failed, retrying...");

            // exponential backoff — each retry waits longer
            // breaks livelock by desynchronizing thread retry timing
            Thread.sleep(50 * attempt);
        }

        // exhausted all retries — fail fast, let caller decide
        System.out.println(thread + " failed after " + maxRetries + " attempts");
        return false;
    }

    public static void main(String[] args) {
        DeadlockPreventionUsingReentrantLocks dp = new DeadlockPreventionUsingReentrantLocks();

        new Thread(() -> {
            try {
                boolean result = dp.transfer("Thread-1");
                System.out.println("Thread-1 transfer result: " + result);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }).start();

        new Thread(() -> {
            try {
                boolean result = dp.transfer("Thread-2");
                System.out.println("Thread-2 transfer result: " + result);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }).start();
    }
}
