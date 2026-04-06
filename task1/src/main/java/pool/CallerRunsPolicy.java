package pool;

/**
 * Rejection policy: run the task in the caller's thread.
 *
 * WHY THIS APPROACH:
 *   - Simple, zero extra dependencies.
 *   - Provides natural back-pressure: the submitting thread is blocked while
 *     running the task, which slows down producers and gives workers time to
 *     drain the queue.
 *   - Never loses a task silently.
 *
 * DOWNSIDES:
 *   - The caller thread is occupied, which can block HTTP-request threads or
 *     event-loop threads and reduce overall throughput.
 *   - If the task is long-running, it may cause latency spikes for the caller.
 *   - Not suitable when the caller thread must not be blocked (e.g., Netty I/O thread).
 */
public class CallerRunsPolicy implements RejectedTaskHandler {

    @Override
    public void onRejected(Runnable task, CustomThreadPool pool) {
        if (!pool.isShutdown()) {
            System.out.printf("[Rejected] Queue full — running task in caller thread: %s%n",
                    Thread.currentThread().getName());
            task.run();
        } else {
            System.out.printf("[Rejected] Pool is shut down, task discarded: %s%n", task);
        }
    }
}
