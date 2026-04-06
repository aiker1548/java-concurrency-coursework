package demo;

import rx.*;


public class Main {

    public static void main(String[] args) throws InterruptedException {
        System.out.println("======= Custom RxJava Demo =======\n");

        // --------------------------------------------------
        // 1. Basic: create → subscribe
        // --------------------------------------------------
        System.out.println("--- 1. Basic Observable ---");
        Observable.<Integer>create(observer -> {
            for (int i = 1; i <= 5; i++) observer.onNext(i);
            observer.onComplete();
        }).subscribe(new PrintObserver<>("basic"));

        // --------------------------------------------------
        // 2. map + filter
        // --------------------------------------------------
        System.out.println("\n--- 2. map + filter ---");
        Observable.<Integer>create(observer -> {
            for (int i = 1; i <= 10; i++) observer.onNext(i);
            observer.onComplete();
        })
        .filter(n -> n % 2 == 0)          // keep even numbers
        .map(n -> "even:" + n)             // convert to String
        .subscribe(new PrintObserver<>("map+filter"));

        // --------------------------------------------------
        // 3. flatMap
        // --------------------------------------------------
        System.out.println("\n--- 3. flatMap ---");
        Observable.<String>create(observer -> {
            observer.onNext("Hello");
            observer.onNext("World");
            observer.onComplete();
        })
        .flatMap(word -> Observable.create(inner -> {
            for (char c : word.toCharArray()) inner.onNext(c);
            inner.onComplete();
        }))
        .subscribe(new PrintObserver<>("flatMap"));

        // --------------------------------------------------
        // 4. Error handling
        // --------------------------------------------------
        System.out.println("\n--- 4. Error handling ---");
        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onError(new RuntimeException("Simulated error!"));
            observer.onNext(3); // Should NOT be received
        }).subscribe(new PrintObserver<>("error-handling"));

        // --------------------------------------------------
        // 5. Disposable — cancel mid-stream
        // --------------------------------------------------
        System.out.println("\n--- 5. Disposable ---");
        Observable.<Integer>create(observer -> {
            for (int i = 1; i <= 10; i++) {
                observer.onNext(i);
            }
            observer.onComplete();
        }).subscribe(new Observer<Integer>() {
            Disposable self;
            int count = 0;
            @Override public void onSubscribe(Disposable d) { self = d; }
            @Override public void onNext(Integer item) {
                System.out.println("[disposable] received: " + item);
                count++;
                if (count == 3) {
                    self.dispose();
                    System.out.println("[disposable] disposed after 3 items");
                }
            }
            @Override public void onError(Throwable t) { System.out.println("[disposable] error: " + t.getMessage()); }
            @Override public void onComplete() { System.out.println("[disposable] complete"); }
        });

        // --------------------------------------------------
        // 6. subscribeOn + observeOn with Schedulers
        // --------------------------------------------------
        System.out.println("\n--- 6. subscribeOn (IO) + observeOn (Single) ---");
        Scheduler io = Schedulers.io();
        Scheduler single = Schedulers.single();

        Observable.<Integer>create(observer -> {
            System.out.println("[source] running on: " + Thread.currentThread().getName());
            for (int i = 1; i <= 3; i++) observer.onNext(i);
            observer.onComplete();
        })
        .subscribeOn(io)
        .map(n -> {
            System.out.println("[map] running on: " + Thread.currentThread().getName());
            return n * 10;
        })
        .observeOn(single)
        .subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) {
                System.out.println("[observer] " + item + " on: " + Thread.currentThread().getName());
            }
            @Override public void onError(Throwable t) { System.out.println("error: " + t.getMessage()); }
            @Override public void onComplete() { System.out.println("[observer] complete"); }
        });

        Thread.sleep(500); // Let async tasks finish

        io.shutdown();
        single.shutdown();

        System.out.println("\n======= Demo finished =======");
    }

    // Reusable observer that prints everything
    static class PrintObserver<T> implements Observer<T> {
        private final String name;
        PrintObserver(String name) { this.name = name; }

        @Override public void onNext(T item) { System.out.println("[" + name + "] onNext: " + item); }
        @Override public void onError(Throwable t) { System.out.println("[" + name + "] onError: " + t.getMessage()); }
        @Override public void onComplete() { System.out.println("[" + name + "] onComplete"); }
    }
}
