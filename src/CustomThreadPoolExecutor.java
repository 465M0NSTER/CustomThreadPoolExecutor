import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Logger;

public class CustomThreadPoolExecutor implements CustomExexutor {

    //Conficurator
    private final int corePoolSize; // - Минимальное (базовок) кол-во потоков

    private final int maxPoolSize; // - Максимальное кол-во потоков

    private final long keepAliveTime; // Время, время простаивания потока

    private final TimeUnit timeUnit; // ед. измерения времени

    private final int queueSize; // кол-во задач в очереди

    private final int minSpareThreads; // Минимальное число резевных потоков(свободных)

    // Work Structur
    private final List<Worker> workers; // Список рабочих мест

    private final CustomThreadFactory threadFactory; // ОбЪект ThreadFactory

    private final AtomicInteger countActiveWorkers = new AtomicInteger(0); // Счетчик авктивных потоков

    private final AtomicInteger countSpare = new AtomicInteger(0); // Cчетчик сбодоных потоков

    private final AtomicInteger roundRobinIndex = new AtomicInteger(0); // Счетчик индекса следующего потока на получение задач

    private final AtomicBoolean isShutdown = new AtomicBoolean(false); // Статус shutdown

    private final AtomicBoolean isShutdownNow = new AtomicBoolean(false); // Статус shutdownNow, ссылаються воркеры

    private final Logger logger = Logger.getLogger("MyPool"); // Создание логгера

    private final ReentrantLock mainLock = new ReentrantLock(); // Блокировка на список воркеров


    public CustomThreadPoolExecutor(int corePoolSize, int maxPoolSize, long keepAliveTime, TimeUnit timeUnit,
                                    int queueSize, int minSpareThreads) {
        // Проверка и выброс ошибки
        if (corePoolSize <= 0) {
            throw new IllegalArgumentException("corePoolSize must be positive: " + corePoolSize);
        }
        if (maxPoolSize <= 0) {
            throw new IllegalArgumentException("maxPoolSize must be positive: " + maxPoolSize);
        }
        if (maxPoolSize < corePoolSize) {
            throw new IllegalArgumentException(
                    String.format("maxPoolSize (%d) must be >= corePoolSize (%d)",
                            maxPoolSize, corePoolSize)
            );
        }

        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
        this.queueSize = queueSize;
        this.minSpareThreads = minSpareThreads;
        this.workers = new ArrayList<>();
        this.threadFactory = new CustomThreadFactory(logger);

        if (maxPoolSize > corePoolSize) {
            for (int i = 0; i < corePoolSize || i < minSpareThreads; i++) {
                addWorker();
            }
        } else {

        }
    }

    @Override
    public void execute(Runnable task) {
        if (!isShutdown.get()) {
            balanceTaskQueues(task);
        } else {
            logger.warning("[Rejected] Discarding oldest task for: " + task);
        }
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        FutureTask<T> futureTask = new FutureTask<>(callable);
        execute(futureTask);
        return futureTask;
    }

    @Override
    public void shutdown() {
        isShutdown.set(true);
        for (Worker item : workers) {
            item.getThread().interrupt();
        }
    }

    @Override
    public void shutdownNow() {
        isShutdown.set(true);
        isShutdownNow.set(true);
        for (Worker item : workers) {
            item.getThread().interrupt();
        }
    }

    private void balanceTaskQueues(Runnable task) { // Метод балансировки задач с скриншотом списка воркеров
        List<Worker> snapshot;
        try {
            mainLock.lock();
            snapshot = new ArrayList<>(workers);
        } finally {
            mainLock.unlock();
        }
        int index;
        int size = snapshot.size();
        int startIndex = Math.abs(roundRobinIndex.getAndIncrement() % size);
        for (int i = 0; i < snapshot.size(); i++) {
            index = (startIndex + i) % size;
            Worker w = snapshot.get(index);
            BlockingQueue<Runnable> queue = w.getQueueTask();
            if (!w.getThread().isInterrupted() && queue.size() != queueSize) {
                queue.offer(task);
                return;
            }
        }
        if (countActiveWorkers.get() < maxPoolSize) { // Создаст нового воркера и отдаст ему сразу задачу
            Worker w = addWorker();
            w.getQueueTask().offer(task);
        } else { // Вызовет ошибку что не может взять задачу
            logger.warning("[Rejected] Discarding oldest task for: " + task);
        }
    }

    private Worker addWorker() { // Метод создает поток, назначет рабочее место и присвает ему поток
        Worker w = new Worker(corePoolSize, queueSize, workers,
                keepAliveTime, timeUnit, minSpareThreads, countActiveWorkers,
                countSpare, isShutdownNow, logger, mainLock);
        Thread thread = threadFactory.newThread(w);
        w.setThread(thread);
        try {
            mainLock.lock();
            workers.add(w);
            countActiveWorkers.getAndIncrement();
        } finally {
            mainLock.unlock();
        }
        thread.start();
        countSpare.getAndIncrement();
        return w;
    }
}
