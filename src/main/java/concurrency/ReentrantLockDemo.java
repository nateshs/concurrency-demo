package concurrency;

/*
 * synchronized vs ReentrantLock
 *
 * Feature                  | synchronized              | ReentrantLock
 * -------------------------|---------------------------|---------------------------
 * Unlock                   | Automatic                 | Manual in finally
 * Try to acquire           | Not possible              | tryLock()
 * Timeout                  | Not possible              | tryLock(500, MILLISECONDS)
 * Interruptible wait       | Not possible              | lockInterruptibly()
 * Multiple conditions      | One wait set, notifyAll() | lock.newCondition() per
 *                          | wakes ALL threads         | condition, signal() wakes
 *                          | (producer + consumer)     | only the RIGHT thread
 *                          |                           | notEmpty.signal() → consumer
 *                          |                           | notFull.signal()  → producer
 * Fairness                 | No guarantee              | new ReentrantLock(true)
 * Observability            | None                      | getQueueLength(), isLocked()
 * Reentrancy               | Yes (silent)              | Yes (explicit, hold count)
 * Code simplicity          | High                      | Low (more boilerplate)
 * Use in production code   | Simple critical section   | Custom structures, legacy
 */
import java.util.LinkedList;
import java.util.Queue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class ReentrantLockDemo {

    private Queue<String> queue = new LinkedList<>();
    private ReentrantLock lock = new ReentrantLock();
    private Condition notEmpty = lock.newCondition(); // consumer waits here
    private Condition notFull = lock.newCondition();  // producer waits here
    private int capacity = 5;

    private void produce(String item) throws InterruptedException {
        lock.lock();
        try {
            while (queue.size() == capacity) {
                notFull.await(); // queue full, producer waits
            }
            queue.offer(item);
            System.out.println("Produced: " + item);
            notEmpty.signal(); // wake up consumer
        } finally {
            lock.unlock();
        }
    }

    private void consume() throws InterruptedException {
        lock.lock();
        try {
            while (queue.isEmpty()) {
                notEmpty.await(); // queue empty, consumer waits
            }
            System.out.println("Consumed: " + queue.poll());
            notFull.signal(); // wake up producer
        } finally {
            lock.unlock();
        }
    }
}

