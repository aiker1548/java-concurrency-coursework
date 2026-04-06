package pool;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Custom thread pool with:
 *  - corePoolSize / maxPoolSize
 *  - keepAliveTime for non-core threads
 *  - bounded shared queue (single BlockingQueue, round-robin not needed per spec)
 *  - minSpareThreads — ensures spare capacity is always available
 *  - CallerRunsPolicy on rejection
 *  - graceful shutdown / shutdownNow
 */
public class CustomThreadPool implements CustomExecutor {

    private final int corePoolSize;
    private final int maxPoolSize;
    private final int minSpareThreads;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;

    private final BlockingQueue<Runnable> taskQueue;
    private final PoolThreadFactory threadFactory;
    private final RejectedTaskHandler rejectedHandler;

    private final List<Thread> threads = new ArrayList<>();
    private final List<Worker> workers = new ArrayList<>();
    private final AtomicInteger activeWorkers = new AtomicInteger(0);

    private final AtomicBoolean shutdown = new AtomicBoolean(false);
    private final AtomicBoolean terminated = new AtomicBoolean(false);

    private final Object lock = new Object();

    // ------------------------------------------------------------------ //
    //  Constructor
    // ------------------------------------------------------------------ //
    public CustomThreadPool(int corePoolSize,
                            int maxPoolSize,
                            long keepAliveTime,
                            TimeUnit timeUnit,
                            int queueSize,
                            int minSpareThreads) {
        this(corePoolSize, maxPoolSize, keepAliveTime, timeUnit,
                queueSize, minSpareThreads, new CallerRunsPolicy());
    }

    public CustomThreadPool(int corePoolSize,
                            int maxPoolSize,
                            long keepAliveTime,
                            TimeUnit timeUnit,
                            int queueSize,
                            int minSpareThreads,
                            RejectedTaskHandler rejectedHandler) {
        if (corePoolSize < 0 || maxPoolSize < corePoolSize || queueSize <= 0)
            throw new IllegalArgumentException("Invalid pool parameters");

        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
        this.minSpareThreads = minSpareThreads;
        this.taskQueue = new LinkedBlockingQueue<>(queueSize);
        this.threadFactory = new PoolThreadFactory("MyPool");
        this.rejectedHandler = rejectedHandler;

        // Pre-start core threads
        for (int i = 0; i < corePoolSize; i++) {
            startWorker();
        }
    }

    // ------------------------------------------------------------------ //
    //  CustomExecutor API
    // ------------------------------------------------------------------ //
    @Override
    public void execute(Runnable command) {
        if (command == null) throw new NullPointerException("Task must not be null");
        if (shutdown.get()) {
            System.out.println("[Rejected] Pool is shut down, task discarded.");
            return;
        }

        synchronized (lock) {
            ensureMinSpareThreads();

            boolean offered = taskQueue.offer(command);
            if (offered) {
                System.out.printf("[Pool] Task accepted into queue: %s%n", command);
            } else {
                // Queue full — try to spin up extra thread up to maxPoolSize
                if (activeWorkers.get() < maxPoolSize) {
                    startWorker();
                    // Try once more after adding a thread
                    offered = taskQueue.offer(command);
                }
                if (!offered) {
                    System.out.printf("[Rejected] Task %s was rejected due to overload!%n", command);
                    rejectedHandler.onRejected(command, this);
                }
            }
        }
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        FutureTask<T> future = new FutureTask<>(callable);
        execute(future);
        return future;
    }

    @Override
    public void shutdown() {
        shutdown.set(true);
        System.out.println("[Pool] Shutdown initiated. Waiting for running tasks to finish...");
    }

    @Override
    public void shutdownNow() {
        shutdown.set(true);
        terminated.set(true);
        synchronized (lock) {
            for (Thread t : threads) {
                t.interrupt();
            }
        }
        System.out.println("[Pool] ShutdownNow: all workers interrupted.");
    }

    // ------------------------------------------------------------------ //
    //  Internal helpers called by Worker
    // ------------------------------------------------------------------ //
    public boolean isShutdown() {
        return shutdown.get();
    }

    public boolean isTerminated() {
        return terminated.get();
    }

    /**
     * Called by Worker to decide whether it should stop (shrink below maxPoolSize).
     * Core threads never shrink; only extra threads created under load do.
     */
    public boolean canShrink() {
        return activeWorkers.get() > corePoolSize;
    }

    public void workerTerminated(Worker worker) {
        synchronized (lock) {
            workers.remove(worker);
            activeWorkers.decrementAndGet();
        }
        // If all workers are gone and we are shutting down — mark terminated
        if (shutdown.get() && activeWorkers.get() == 0) {
            terminated.set(true);
            System.out.println("[Pool] All workers finished. Pool terminated.");
        }
    }

    // ------------------------------------------------------------------ //
    //  Private helpers
    // ------------------------------------------------------------------ //
    private void startWorker() {
        Worker worker = new Worker(taskQueue, this, keepAliveTime, timeUnit);
        Thread t = threadFactory.newThread(worker);
        workers.add(worker);
        threads.add(t);
        activeWorkers.incrementAndGet();
        t.start();
    }

    /**
     * If free threads < minSpareThreads, add more threads (up to maxPoolSize).
     * Must be called under lock.
     */
    private void ensureMinSpareThreads() {
        long idleCount = workers.stream().filter(w -> w.idle).count();
        while (idleCount < minSpareThreads && activeWorkers.get() < maxPoolSize) {
            startWorker();
            idleCount++;
        }
    }

    /** Blocks until all submitted tasks finish (after shutdown() is called). */
    public void awaitTermination() throws InterruptedException {
        while (!terminated.get() && activeWorkers.get() > 0) {
            Thread.sleep(100);
        }
    }
}
