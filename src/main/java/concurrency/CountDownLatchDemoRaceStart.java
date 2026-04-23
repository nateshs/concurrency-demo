package concurrency;

import java.util.concurrent.CountDownLatch;

/*
 * CountDownLatch Patterns
 *
 * Pattern       | Count    | Who calls await()   | Who calls countDown()
 * --------------|----------|---------------------|----------------------
 * Finish line   | N workers| Main/manager        | Each worker when done
 * Starting gun  | 1        | All workers         | Main when ready
 */
public class CountDownLatchDemoRaceStart {
    public static void main(String[] args) throws InterruptedException {
        CountDownLatch startSignal = new CountDownLatch(1); // just 1 count

        for (int i = 1; i <= 5; i++) {
            int runnerId = i;
            new Thread(() -> {
                try {
                    System.out.println("Runner " + runnerId + " ready...");
                    startSignal.await(); // all runners wait here
                    System.out.println("Runner " + runnerId + " running!");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }).start();
        }

        Thread.sleep(2000); // simulate preparation time
        System.out.println("GO!");
        startSignal.countDown(); // releases all runners at once
    }
}