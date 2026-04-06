package pool;

@FunctionalInterface
public interface RejectedTaskHandler {
    /**
     * Called when a task cannot be accepted into the pool.
     *
     * @param task the rejected task
     * @param pool the pool that rejected it
     */
    void onRejected(Runnable task, CustomThreadPool pool);
}
