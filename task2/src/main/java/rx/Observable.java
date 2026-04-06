package rx;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Core reactive type. Wraps a source (OnSubscribe) and provides fluent operators.
 */
public class Observable<T> {

    @FunctionalInterface
    public interface OnSubscribe<T> {
        void subscribe(Observer<T> observer);
    }

    private final OnSubscribe<T> source;

    private Observable(OnSubscribe<T> source) {
        this.source = source;
    }

    // ------------------------------------------------------------------ //
    //  Factory
    // ------------------------------------------------------------------ //

    /** Create an Observable from a custom subscription function. */
    public static <T> Observable<T> create(OnSubscribe<T> source) {
        return new Observable<>(source);
    }

    // ------------------------------------------------------------------ //
    //  Subscribe
    // ------------------------------------------------------------------ //

    /**
     * Subscribes the observer to this Observable.
     * Returns a Disposable that can cancel the subscription.
     */
    public Disposable subscribe(Observer<T> observer) {
        AtomicBoolean disposed = new AtomicBoolean(false);
        AtomicBoolean terminated = new AtomicBoolean(false);

        // Wrap the observer so it stops emitting after dispose() or terminal event
        Observer<T> safeObserver = new Observer<T>() {
            @Override
            public void onNext(T item) {
                if (!disposed.get() && !terminated.get()) observer.onNext(item);
            }

            @Override
            public void onError(Throwable t) {
                if (!disposed.get() && terminated.compareAndSet(false, true)) observer.onError(t);
            }

            @Override
            public void onComplete() {
                if (!disposed.get() && terminated.compareAndSet(false, true)) observer.onComplete();
            }
        };

        Disposable disposable = new Disposable() {
            @Override public void dispose() { disposed.set(true); }
            @Override public boolean isDisposed() { return disposed.get(); }
        };

        observer.onSubscribe(disposable);

        try {
            source.subscribe(safeObserver);
        } catch (Exception e) {
            safeObserver.onError(e);
        }

        return disposable;
    }

    // ------------------------------------------------------------------ //
    //  Operators
    // ------------------------------------------------------------------ //

    /**
     * map — transforms each item emitted by the source.
     */
    public <R> Observable<R> map(Function<T, R> mapper) {
        return Observable.create(observer ->
                this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        try {
                            observer.onNext(mapper.apply(item));
                        } catch (Exception e) {
                            observer.onError(e);
                        }
                    }

                    @Override public void onError(Throwable t) { observer.onError(t); }
                    @Override public void onComplete() { observer.onComplete(); }
                })
        );
    }

    /**
     * filter — only passes items that satisfy the predicate.
     */
    public Observable<T> filter(Predicate<T> predicate) {
        return Observable.create(observer ->
                this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        try {
                            if (predicate.test(item)) observer.onNext(item);
                        } catch (Exception e) {
                            observer.onError(e);
                        }
                    }

                    @Override public void onError(Throwable t) { observer.onError(t); }
                    @Override public void onComplete() { observer.onComplete(); }
                })
        );
    }

    /**
     * flatMap — maps each item to a new Observable and merges all results.
     */
    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        return Observable.create(observer ->
                this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        try {
                            Observable<R> inner = mapper.apply(item);
                            inner.subscribe(new Observer<R>() {
                                @Override public void onNext(R r) { observer.onNext(r); }
                                @Override public void onError(Throwable t) { observer.onError(t); }
                                @Override public void onComplete() { /* inner completed, outer still running */ }
                            });
                        } catch (Exception e) {
                            observer.onError(e);
                        }
                    }

                    @Override public void onError(Throwable t) { observer.onError(t); }
                    @Override public void onComplete() { observer.onComplete(); }
                })
        );
    }

    // ------------------------------------------------------------------ //
    //  Thread control
    // ------------------------------------------------------------------ //

    /**
     * subscribeOn — the source subscription runs on the given Scheduler.
     */
    public Observable<T> subscribeOn(Scheduler scheduler) {
        return Observable.create(observer -> {
            CountDownLatch latch = new CountDownLatch(1);
            scheduler.execute(() -> {
                try {
                    this.subscribe(observer);
                } finally {
                    latch.countDown();
                }
            });
            try {
                latch.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    /**
     * observeOn — downstream (onNext/onError/onComplete) runs on the given Scheduler.
     */
    public Observable<T> observeOn(Scheduler scheduler) {
        return Observable.create(observer ->
                this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        scheduler.execute(() -> observer.onNext(item));
                    }

                    @Override
                    public void onError(Throwable t) {
                        scheduler.execute(() -> observer.onError(t));
                    }

                    @Override
                    public void onComplete() {
                        scheduler.execute(observer::onComplete);
                    }
                })
        );
    }
}
