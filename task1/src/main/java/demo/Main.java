package demo;

import pool.CustomThreadPool;

import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class Main {

    public static void main(String[] args) throws InterruptedException {
        System.out.println("======= Custom ThreadPool Demo =======\n");

        CustomThreadPool pool = new CustomThreadPool(
                2,                  // corePoolSize
                4,                  // maxPoolSize
                5, TimeUnit.SECONDS,// keepAliveTime
                5,                  // queueSize
                1                   // minSpareThreads
        );

        // --------------------------------------------------
        // 1. Normal tasks — should be accepted and executed
        // --------------------------------------------------
        System.out.println("\n--- Submitting 6 normal tasks ---");
        for (int i = 1; i <= 6; i++) {
            final int id = i;
            pool.execute(new NamedTask("Task-" + id, 500));
        }

        Thread.sleep(2000);

        // --------------------------------------------------
        // 2. submit() returning a Future
        // --------------------------------------------------
        System.out.println("\n--- Submitting a Callable via submit() ---");
        Future<String> future = pool.submit(() -> {
            Thread.sleep(300);
            return "Hello from Callable!";
        });
        try {
            System.out.println("[Main] Future result: " + future.get());
        } catch (Exception e) {
            System.out.println("[Main] Future error: " + e.getMessage());
        }

        // --------------------------------------------------
        // 3. Overload — trigger rejection policy
        // --------------------------------------------------
        System.out.println("\n--- Overloading pool to trigger rejection ---");
        for (int i = 1; i <= 15; i++) {
            pool.execute(new NamedTask("HeavyTask-" + i, 1000));
        }

        Thread.sleep(1000);

        // --------------------------------------------------
        // 4. Shutdown and await completion
        // --------------------------------------------------
        System.out.println("\n--- Calling shutdown() ---");
        pool.shutdown();
        pool.awaitTermination();

        System.out.println("\n======= Demo finished =======");
    }

    // ------------------------------------------------------------------ //
    //  Simple named task for demonstration
    // ------------------------------------------------------------------ //
    static class NamedTask implements Runnable {
        private final String name;
        private final long sleepMs;

        NamedTask(String name, long sleepMs) {
            this.name = name;
            this.sleepMs = sleepMs;
        }

        @Override
        public void run() {
            System.out.printf("[Task] %s started on %s%n", name, Thread.currentThread().getName());
            try {
                Thread.sleep(sleepMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            System.out.printf("[Task] %s finished.%n", name);
        }

        @Override
        public String toString() {
            return name;
        }
    }
}
