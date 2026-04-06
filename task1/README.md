# Custom ThreadPool — Отчёт

## Архитектура

Пул состоит из 5 классов:

| Класс | Роль |
|---|---|
| `CustomExecutor` | Интерфейс пула (execute, submit, shutdown, shutdownNow) |
| `CustomThreadPool` | Основная реализация пула |
| `Worker` | Рабочий поток, читает задачи из очереди |
| `PoolThreadFactory` | Создаёт потоки с уникальными именами |
| `CallerRunsPolicy` | Политика отказа |

### Схема работы

```
submit(task)
    │
    ▼
ensureMinSpareThreads()  ← если idle < minSpareThreads, добавляем поток
    │
    ▼
taskQueue.offer(task)
    │ не влезло?
    ▼
activeWorkers < maxPoolSize? → startWorker() → retry offer
    │ всё равно не влезло?
    ▼
CallerRunsPolicy.onRejected()
```

### Очередь задач

Используется **одна общая `LinkedBlockingQueue`** на все воркеры.  
Round Robin / Least Loaded не реализованы — задание помечает это как необязательное, а стандартная `BlockingQueue` уже обеспечивает честное распределение через FIFO без дополнительных накладных расходов.

---

## Политика отказа — CallerRunsPolicy

**Выбранный подход**: задача выполняется в вызывающем потоке.

**Почему**: даёт естественный back-pressure — производитель задач замедляется сам, давая пулу время разгрузиться. Задача не теряется.

**Недостатки**:
- Блокирует поток вызывающего (HTTP-обработчик, event loop) — может вызвать latency spike.
- Не подходит для Netty/Vert.x, где I/O-поток нельзя занимать.

---

## minSpareThreads

Перед каждым `execute()` проверяем количество idle-воркеров. Если `idle < minSpareThreads` и `activeWorkers < maxPoolSize` — запускаем новый поток. Это гарантирует запас свободных потоков даже при скачке нагрузки.

---

## Анализ производительности

| Характеристика | Наш пул | `ThreadPoolExecutor` (JDK) | Tomcat NIO |
|---|---|---|---|
| Очередь | 1 общая FIFO | 1 общая (настраиваемая) | Отдельные per-connector |
| Work stealing | Нет | Нет (ForkJoinPool — есть) | Нет |
| Мониторинг | println | JMX, getActiveCount() | JMX + AccessLog |
| Overhead | Минимальный | Минимальный | Выше (HTTP parsing) |

Наш пул сопоставим с `ThreadPoolExecutor` по архитектуре, но лишён JMX, метрик и battle-tested corner cases. Для продакшна — использовать JDK. Для обучения и понимания — наш вариант прозрачнее.

### Оптимальные параметры (эмпирически)

| Нагрузка | corePoolSize | maxPoolSize | queueSize | keepAlive |
|---|---|---|---|---|
| CPU-bound | N (число ядер) | N | 2×N | 30s |
| I/O-bound | N×2 | N×8 | 100 | 60s |
| Смешанная | N×2 | N×4 | 50 | 30s |

Где N = `Runtime.getRuntime().availableProcessors()`.

---

## Запуск

```bash
cd task1
mvn package -q
java -jar target/threadpool-demo.jar
```

Ожидаемый вывод содержит: создание потоков `[ThreadFactory]`, принятие задач `[Pool]`, выполнение `[Worker]`, rejection при перегрузке `[Rejected]`, завершение `[Worker] ... terminated`.
