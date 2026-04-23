package concurrency;

import java.util.concurrent.CountDownLatch;

/*
Think of it as a starting gun or a finish line counter. You set a count, threads count it down, and whoever is waiting on await() unblocks when it hits zero.
Classic problem: Workers must finish before the manager summarizes
 */
public class CountDownLatchDemoWorkerManager {
    public static void main(String[] args) throws InterruptedException {
        int workerCount = 3;
        CountDownLatch latch = new CountDownLatch(workerCount);

        for (int i = 1; i <= workerCount; i++) {
            int workerId = i;
            new Thread(() -> {
                try {
                    System.out.println("Worker " + workerId + " started");
                    Thread.sleep(workerId * 1000); // simulate work
                    System.out.println("Worker " + workerId + " done");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    latch.countDown(); // decrement counter
                }
            }).start();
        }

        System.out.println("Manager waiting...");
        latch.await(); // blocks until count hits 0
        System.out.println("All workers done. Manager summarizing.");
    }
}
