package pool;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

public class PoolThreadFactory implements ThreadFactory {

    private final String poolName;
    private final AtomicInteger counter = new AtomicInteger(1);

    public PoolThreadFactory(String poolName) {
        this.poolName = poolName;
    }

    @Override
    public Thread newThread(Runnable r) {
        String name = poolName + "-worker-" + counter.getAndIncrement();
        Thread t = new Thread(r, name);
        t.setDaemon(false);
        System.out.printf("[ThreadFactory] Creating new thread: %s%n", name);
        return t;
    }
}
