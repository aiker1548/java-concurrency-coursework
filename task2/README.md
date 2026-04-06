# Custom RxJava — Отчёт

## Архитектура

```
Observable<T>
  │  create(OnSubscribe)
  │  map / filter / flatMap
  │  subscribeOn / observeOn
  │
  ▼
Observer<T>          ← onNext / onError / onComplete
Disposable           ← dispose() / isDisposed()
Scheduler            ← execute(Runnable)
  ├─ IOThreadScheduler       (CachedThreadPool)
  ├─ ComputationScheduler    (FixedThreadPool, CPU cores)
  └─ SingleThreadScheduler   (1 thread)
```

### Observable

Хранит `OnSubscribe<T>` — функцию, вызываемую при подписке. Каждый оператор (`map`, `filter`, `flatMap`) создаёт **новый** `Observable`, оборачивающий предыдущий. Это ленивая цепочка: ничего не исполняется до вызова `subscribe()`.

При подписке наблюдатель оборачивается в `safeObserver`, который проверяет `disposed` перед каждым вызовом — так реализуется отмена.

### Операторы

| Оператор | Принцип |
|---|---|
| `map(f)` | Для каждого `onNext(item)` вызывает `onNext(f(item))` |
| `filter(p)` | Пропускает `onNext` только если `p.test(item) == true` |
| `flatMap(f)` | Каждый item → новый `Observable<R>`, подписываемся на него, результаты сливаем в общий поток |

### Schedulers

| Scheduler | Реализация | Когда использовать |
|---|---|---|
| `IOThreadScheduler` | `CachedThreadPool` | Сетевые запросы, чтение файлов — потоки ждут I/O |
| `ComputationScheduler` | `FixedThreadPool(nCPU)` | Тяжёлые вычисления — не более N потоков, нет context-switch overhead |
| `SingleThreadScheduler` | `SingleThreadExecutor` | Запись в UI, последовательный доступ к ресурсу |

### subscribeOn vs observeOn

- **`subscribeOn(s)`** — переносит запуск `source.subscribe()` на планировщик `s`. Влияет на поток, в котором работает источник данных.
- **`observeOn(s)`** — переносит обработку (`onNext`, `onError`, `onComplete`) на планировщик `s`. Влияет на downstream.

Типичный паттерн:
```java
Observable.create(source)
    .subscribeOn(Schedulers.io())        // данные грузятся в IO-пуле
    .observeOn(Schedulers.single())      // обновление UI — в одном потоке
    .subscribe(observer);
```

---

## Тестирование

8 unit-тестов в `ObservableTest`:

| Тест | Что проверяет |
|---|---|
| `testBasicCreateAndSubscribe` | Базовая подписка, порядок элементов |
| `testMap` | Трансформация элементов |
| `testFilter` | Фильтрация по предикату |
| `testFlatMap` | Преобразование в вложенный поток |
| `testOnError` | Ошибка останавливает поток, не приходит лишних onNext |
| `testDisposable` | Отмена подписки после 3 элементов |
| `testSubscribeOnIOScheduler` | Источник выполняется на rx-io потоке |
| `testObserveOnSingleScheduler` | Все onNext приходят на rx-single потоке |

---

## Запуск

```bash
# Демо
cd task2
mvn package -q
java -jar target/rxjava-demo.jar

# Тесты
mvn test
```
