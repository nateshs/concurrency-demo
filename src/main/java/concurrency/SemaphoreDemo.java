package concurrency;
import java.util.concurrent.Semaphore;


/**
 * A Semaphore is simpler to think about — it's a counter with rules:
 * Counter goes down when a thread acquires
 * Counter goes up when a thread releases
 * If counter hits 0, acquiring thread blocks
 *
 * Classic problem to demonstrate it: Bounded queue / parking lot
 * Key difference from synchronized
 * synchronized is binary — locked or unlocked.
 * Semaphore lets N threads in simultaneously, you control the number.
 */
public class SemaphoreDemo {
    private final Semaphore slots = new Semaphore(3); // only 3 cars allowed

    public void park(String car) throws InterruptedException {
        slots.acquire();  // take a slot, blocks if full

        try {
            System.out.println(car + " parked. Slots left: " + slots.availablePermits());
            Thread.sleep(2000); // simulate parking time
            System.out.println(car + " leaving.");
        }  finally {
            slots.release();  // free the slot
        }
    }

    public static void main(String[] args) {
        SemaphoreDemo lot = new SemaphoreDemo();
        for (int i = 1; i <= 6; i++) {
            String car = "Car-" + i;
            new Thread(() -> {
                try { lot.park(car); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }).start();
        }
    }
}