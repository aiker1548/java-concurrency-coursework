package pool;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class Worker implements Runnable {

    private final BlockingQueue<Runnable> queue;
    private final CustomThreadPool pool;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;
    private final AtomicBoolean running = new AtomicBoolean(true);

    // Exposed so the pool can track idle state
    volatile boolean idle = false;

    public Worker(BlockingQueue<Runnable> queue,
                  CustomThreadPool pool,
                  long keepAliveTime,
                  TimeUnit timeUnit) {
        this.queue = queue;
        this.pool = pool;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
    }

    public void stop() {
        running.set(false);
    }

    @Override
    public void run() {
        String name = Thread.currentThread().getName();
        try {
            while (running.get() && !pool.isTerminated()) {

                // Check shutdown: process remaining tasks but honour shutdownNow
                if (pool.isShutdown() && queue.isEmpty()) {
                    break;
                }

                idle = true;
                Runnable task = queue.poll(keepAliveTime, timeUnit);
                idle = false;

                if (task == null) {
                    // Idle timeout hit
                    if (pool.canShrink()) {
                        System.out.printf("[Worker] %s idle timeout, stopping.%n", name);
                        break;
                    }
                    // Core thread — keep spinning
                    continue;
                }

                System.out.printf("[Worker] %s executes %s%n", name, task);
                try {
                    task.run();
                } catch (Exception e) {
                    System.out.printf("[Worker] %s caught exception: %s%n", name, e.getMessage());
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            pool.workerTerminated(this);
            System.out.printf("[Worker] %s terminated.%n", name);
        }
    }
}
