package rx;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ObservableTest {

    // Helper: collect all onNext items synchronously
    private <T> List<T> collect(Observable<T> obs) {
        List<T> result = new ArrayList<>();
        obs.subscribe(new Observer<T>() {
            @Override public void onNext(T item) { result.add(item); }
            @Override public void onError(Throwable t) { throw new RuntimeException(t); }
            @Override public void onComplete() {}
        });
        return result;
    }

    // ------------------------------------------------------------------ //

    @Test
    void testBasicCreateAndSubscribe() {
        List<Integer> items = collect(Observable.create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onNext(3);
            observer.onComplete();
        }));
        assertEquals(List.of(1, 2, 3), items);
    }

    @Test
    void testMap() {
        List<String> items = collect(
                Observable.<Integer>create(o -> { o.onNext(1); o.onNext(2); o.onComplete(); })
                        .map(n -> "item" + n)
        );
        assertEquals(List.of("item1", "item2"), items);
    }

    @Test
    void testFilter() {
        List<Integer> items = collect(
                Observable.<Integer>create(o -> {
                    for (int i = 1; i <= 6; i++) o.onNext(i);
                    o.onComplete();
                }).filter(n -> n % 2 == 0)
        );
        assertEquals(List.of(2, 4, 6), items);
    }

    @Test
    void testFlatMap() {
        List<String> items = collect(
                Observable.<String>create(o -> { o.onNext("AB"); o.onNext("CD"); o.onComplete(); })
                        .flatMap(s -> Observable.create(inner -> {
                            for (char c : s.toCharArray()) inner.onNext(String.valueOf(c));
                            inner.onComplete();
                        }))
        );
        assertEquals(List.of("A", "B", "C", "D"), items);
    }

    @Test
    void testOnError() {
        List<String> errors = new ArrayList<>();
        Observable.<Integer>create(o -> {
            o.onNext(1);
            o.onError(new RuntimeException("boom"));
            o.onNext(2); // should NOT arrive
        }).subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) { /* ignore */ }
            @Override public void onError(Throwable t) { errors.add(t.getMessage()); }
            @Override public void onComplete() {}
        });
        assertEquals(List.of("boom"), errors);
    }

    @Test
    void testDisposable() {
        List<Integer> received = new ArrayList<>();
        Disposable[] ref = new Disposable[1];
        Observable.<Integer>create(o -> {
            for (int i = 1; i <= 10; i++) o.onNext(i);
            o.onComplete();
        }).subscribe(new Observer<Integer>() {
            @Override public void onSubscribe(Disposable d) { ref[0] = d; }
            @Override public void onNext(Integer item) {
                received.add(item);
                if (item == 3) ref[0].dispose();
            }
            @Override public void onError(Throwable t) {}
            @Override public void onComplete() {}
        });
        // Items 1, 2, 3 arrive; after dispose, 4..10 should be blocked
        assertTrue(received.size() <= 3);
        assertTrue(ref[0].isDisposed());
    }

    @Test
    void testSubscribeOnIOScheduler() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        List<String> threadNames = new ArrayList<>();
        Scheduler io = Schedulers.io();

        Observable.<Integer>create(o -> {
            threadNames.add(Thread.currentThread().getName());
            o.onNext(42);
            o.onComplete();
        })
        .subscribeOn(io)
        .subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) {}
            @Override public void onError(Throwable t) { latch.countDown(); }
            @Override public void onComplete() { latch.countDown(); }
        });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertFalse(threadNames.isEmpty());
        assertTrue(threadNames.get(0).startsWith("rx-io"), "Should run on IO thread, was: " + threadNames.get(0));
        io.shutdown();
    }

    @Test
    void testObserveOnSingleScheduler() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(3);
        List<String> observerThreads = new ArrayList<>();
        Scheduler single = Schedulers.single();

        Observable.<Integer>create(o -> {
            o.onNext(1); o.onNext(2); o.onNext(3); o.onComplete();
        })
        .observeOn(single)
        .subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) {
                observerThreads.add(Thread.currentThread().getName());
                latch.countDown();
            }
            @Override public void onError(Throwable t) {}
            @Override public void onComplete() {}
        });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertTrue(observerThreads.stream().allMatch(n -> n.equals("rx-single")),
                "All onNext should run on rx-single thread");
        single.shutdown();
    }
}
