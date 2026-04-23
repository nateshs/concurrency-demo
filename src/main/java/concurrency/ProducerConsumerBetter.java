package concurrency;

import java.util.LinkedList;
import java.util.Queue;
import java.util.Random;

/**
 * The problem with this implementation
 * Both threads are in busy-wait loops — they spin continuously even
 * when there's nothing to do.
 * This burns CPU needlessly.
 */
public class ProducerConsumerBetter {

    private Queue<String> queue = new LinkedList<String>();
    private Object lock = new Object();
    private Random random = new Random();

    private void produce() throws InterruptedException {

        while (true) {
            synchronized (lock) {
                if (queue.isEmpty()) {
                    queue.offer(String.valueOf(random.nextInt()));
                    lock.notifyAll(); // All is important. notify only wakes up only on
                    // one random thread. This can cause Deadlock. Imagine consumer thread waking up
                    // wakes up another consumer thread instead of producer thread.
                } else {
                    lock.wait(); // CPU Saved. Threads are busy waiting.
                }
            }
        }
    }

    private void consume() {
        while (true) {
            synchronized (lock) {
                if (!queue.isEmpty()) {
                    System.out.println("Element in the queue " + queue.poll());
                    lock.notifyAll();
                } else {
                    try {
                        lock.wait(); // CPU Saved. Threads are busy waiting.
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
            }
        }
    }

    public static void main(String[] args) {
        ProducerConsumerBetter producerConsumer = new ProducerConsumerBetter();

        Thread producer = new Thread(new Runnable() {
            @Override
            public void run() {
                try {
                    producerConsumer.produce();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
        });


        Thread consumer = new Thread(producerConsumer::consume);

        producer.start();
        consumer.start();
    }
}
