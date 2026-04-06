package rx;

public interface Observer<T> {
    default void onSubscribe(Disposable d) {}
    void onNext(T item);
    void onError(Throwable t);
    void onComplete();
}
