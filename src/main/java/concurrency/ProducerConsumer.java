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
public class ProducerConsumer {

    private Queue<String> queue = new LinkedList<String>();
    private final Object lock = new Object();
    private final Random random = new Random();

    private void produce() {

        while (true) {
            synchronized (lock) {
                if (queue.isEmpty()) {
                    queue.offer(String.valueOf(random.nextInt()));
                }
            }
        }
    }

    private void consume() {
        while (true) {
            synchronized (lock) {
                if (!queue.isEmpty()) {
                    System.out.println("Element in the queue " + queue.poll());
                }
            }
        }
    }

    public static void main(String[] args) {
        ProducerConsumer producerConsumer = new ProducerConsumer();

        Thread producer = new Thread(new Runnable() {
            @Override
            public void run() {
                producerConsumer.produce();
            }
        });


        Thread consumer = new Thread(producerConsumer::consume);
        producer.start();
        consumer.start();
    }
}
