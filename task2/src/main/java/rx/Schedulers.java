package rx;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * IOThreadScheduler — unbounded cached thread pool.
 * Best for I/O-bound tasks (network, disk) where threads spend most time waiting.
 * Threads are reused if idle; new ones are created on demand.
 */
public class Schedulers {

    public static Scheduler io() {
        return new IOThreadScheduler();
    }

    public static Scheduler computation() {
        return new ComputationScheduler();
    }

    public static Scheduler single() {
        return new SingleThreadScheduler();
    }

    // ------------------------------------------------------------------ //

    /**
     * Analogous to RxJava's Schedulers.io().
     * Uses CachedThreadPool — good for many short-lived I/O tasks.
     */
    static class IOThreadScheduler implements Scheduler {
        private final ExecutorService executor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "rx-io-" + System.nanoTime());
            t.setDaemon(true);
            return t;
        });

        @Override
        public void execute(Runnable task) { executor.execute(task); }

        @Override
        public void shutdown() { executor.shutdown(); }
    }

    /**
     * Analogous to RxJava's Schedulers.computation().
     * Uses FixedThreadPool sized to available CPU cores — good for CPU-bound work.
     */
    static class ComputationScheduler implements Scheduler {
        private final ExecutorService executor = Executors.newFixedThreadPool(
                Runtime.getRuntime().availableProcessors(), r -> {
                    Thread t = new Thread(r, "rx-computation-" + System.nanoTime());
                    t.setDaemon(true);
                    return t;
                });

        @Override
        public void execute(Runnable task) { executor.execute(task); }

        @Override
        public void shutdown() { executor.shutdown(); }
    }

    /**
     * Analogous to RxJava's Schedulers.single().
     * Uses a single background thread — guarantees sequential execution.
     */
    static class SingleThreadScheduler implements Scheduler {
        private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "rx-single");
            t.setDaemon(true);
            return t;
        });

        @Override
        public void execute(Runnable task) { executor.execute(task); }

        @Override
        public void shutdown() { executor.shutdown(); }
    }
}
