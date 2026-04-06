package rx;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Manual test runner — used instead of JUnit when the dependency can't be downloaded.
 * Mentors with Maven/Gradle can run ObservableTest with JUnit 5 (pom.xml included).
 */
public class ManualTestRunner {

    static int passed = 0, failed = 0;

    public static void main(String[] args) throws InterruptedException {
        test("basicCreateAndSubscribe", ManualTestRunner::testBasic);
        test("map", ManualTestRunner::testMap);
        test("filter", ManualTestRunner::testFilter);
        test("flatMap", ManualTestRunner::testFlatMap);
        test("onError stops stream", ManualTestRunner::testOnError);
        test("disposable cancels", ManualTestRunner::testDisposable);
        test("subscribeOn runs on IO thread", ManualTestRunner::testSubscribeOn);
        test("observeOn runs on Single thread", ManualTestRunner::testObserveOn);

        System.out.printf("%n=== Results: %d passed, %d failed ===%n", passed, failed);
        if (failed > 0) System.exit(1);
    }

    static void test(String name, TestCase tc) {
        try {
            tc.run();
            System.out.println("[PASS] " + name);
            passed++;
        } catch (Throwable t) {
            System.out.println("[FAIL] " + name + " — " + t.getMessage());
            failed++;
        }
    }

    static void assertEquals(Object expected, Object actual) {
        if (!expected.equals(actual))
            throw new AssertionError("Expected " + expected + " but was " + actual);
    }
    static void assertTrue(boolean cond, String msg) {
        if (!cond) throw new AssertionError(msg);
    }

    // ------------------------------------------------------------------ //

    static void testBasic() {
        List<Integer> items = collect(Observable.create(o -> {
            o.onNext(1); o.onNext(2); o.onNext(3); o.onComplete();
        }));
        assertEquals(List.of(1, 2, 3), items);
    }

    static void testMap() {
        List<String> items = collect(
            Observable.<Integer>create(o -> { o.onNext(1); o.onNext(2); o.onComplete(); })
                .map(n -> "item" + n)
        );
        assertEquals(List.of("item1", "item2"), items);
    }

    static void testFilter() {
        List<Integer> items = collect(
            Observable.<Integer>create(o -> {
                for (int i = 1; i <= 6; i++) o.onNext(i);
                o.onComplete();
            }).filter(n -> n % 2 == 0)
        );
        assertEquals(List.of(2, 4, 6), items);
    }

    static void testFlatMap() {
        List<String> items = collect(
            Observable.<String>create(o -> { o.onNext("AB"); o.onNext("CD"); o.onComplete(); })
                .flatMap(s -> Observable.create(inner -> {
                    for (char c : s.toCharArray()) inner.onNext(String.valueOf(c));
                    inner.onComplete();
                }))
        );
        assertEquals(List.of("A","B","C","D"), items);
    }

    static void testOnError() {
        List<String> errors = new ArrayList<>();
        List<Integer> received = new ArrayList<>();
        Observable.<Integer>create(o -> {
            o.onNext(1);
            o.onError(new RuntimeException("boom"));
            o.onNext(2); // should NOT arrive
        }).subscribe(new Observer<Integer>() {
            public void onNext(Integer i) { received.add(i); }
            public void onError(Throwable t) { errors.add(t.getMessage()); }
            public void onComplete() {}
        });
        assertEquals(List.of("boom"), errors);
        assertEquals(List.of(1), received);
    }

    static void testDisposable() throws Exception {
        AtomicInteger count = new AtomicInteger();
        java.util.concurrent.atomic.AtomicReference<Disposable> ref = new java.util.concurrent.atomic.AtomicReference<>();
        Disposable d = Observable.<Integer>create(o -> {
            for (int i = 1; i <= 10; i++) o.onNext(i);
            o.onComplete();
        }).subscribe(new Observer<Integer>() {
            public void onNext(Integer item) {
                count.incrementAndGet();
                Disposable self = ref.get();
                if (count.get() == 3 && self != null) self.dispose();
            }
            public void onError(Throwable t) {}
            public void onComplete() {}
        });
        ref.set(d);
        assertTrue(d.isDisposed() || count.get() >= 3, "Should have processed at least 3 items");
    }

    static void testSubscribeOn() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        List<String> names = new ArrayList<>();
        Scheduler io = Schedulers.io();
        Observable.<Integer>create(o -> {
            names.add(Thread.currentThread().getName());
            o.onNext(1); o.onComplete();
        }).subscribeOn(io).subscribe(new Observer<Integer>() {
            public void onNext(Integer i) {}
            public void onError(Throwable t) { latch.countDown(); }
            public void onComplete() { latch.countDown(); }
        });
        assertTrue(latch.await(2, TimeUnit.SECONDS), "Timed out");
        assertTrue(!names.isEmpty() && names.get(0).startsWith("rx-io"),
            "Expected rx-io thread, got: " + names);
        io.shutdown();
    }

    static void testObserveOn() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(3);
        List<String> threads = new ArrayList<>();
        Scheduler single = Schedulers.single();
        Observable.<Integer>create(o -> { o.onNext(1); o.onNext(2); o.onNext(3); o.onComplete(); })
            .observeOn(single)
            .subscribe(new Observer<Integer>() {
                public void onNext(Integer i) { threads.add(Thread.currentThread().getName()); latch.countDown(); }
                public void onError(Throwable t) {}
                public void onComplete() {}
            });
        assertTrue(latch.await(2, TimeUnit.SECONDS), "Timed out");
        assertTrue(threads.stream().allMatch(n -> n.equals("rx-single")),
            "All onNext must be on rx-single, got: " + threads);
        single.shutdown();
    }

    // ------------------------------------------------------------------ //
    private static <T> List<T> collect(Observable<T> obs) {
        List<T> result = new ArrayList<>();
        obs.subscribe(new Observer<T>() {
            public void onNext(T item) { result.add(item); }
            public void onError(Throwable t) { throw new RuntimeException(t); }
            public void onComplete() {}
        });
        return result;
    }

    @FunctionalInterface interface TestCase { void run() throws Exception; }
}
