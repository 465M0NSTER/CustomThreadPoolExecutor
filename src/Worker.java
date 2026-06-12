import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Logger;

public class Worker implements Runnable {
    // Ссылки на переменный из объекта пула
    private final int corePoolSize; // - Кол-во core thread в основном потоке.
    private final List<Worker> workers; // - Cписок вокеров из основного потока
    private final long keepAliveTime; // - Время жизни потока
    private final TimeUnit timeUnit; // - ед. измерения времени
    private final int minSpareThreads; // Кол-во возможного резерва
    private final AtomicInteger countActiveWorkers; // Коли-во активных рабочих
    private final AtomicInteger countSpare; // Кол-во свободны потоков  вреальном времени
    private final AtomicBoolean isShutdownNow; // - Состояние потока
    private final Logger logger;
    private final ReentrantLock mainLock;

    private final BlockingQueue<Runnable> queueTask; // - Локальная очередь задач в рабочеко
    private Thread thread;

    public Worker(int corePoolSize, int sizeQueue, List<Worker> workers, long keepAliveTime,
                  TimeUnit timeUnit, int minSpareThreads, AtomicInteger countActiveWorkers,
                  AtomicInteger countSpare, AtomicBoolean isShutdownNow,
                  Logger logger, ReentrantLock mainLock) {
        this.corePoolSize = corePoolSize;
        this.workers = workers;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
        this.minSpareThreads = minSpareThreads;
        this.countActiveWorkers = countActiveWorkers;
        this.countSpare = countSpare;
        this.logger = logger;
        this.mainLock = mainLock;

        this.queueTask = new LinkedBlockingQueue<>(sizeQueue);
        this.isShutdownNow = isShutdownNow;
    }

    public Thread getThread() {
        return thread;
    }

    public void setThread(Thread thread) {
        this.thread = thread;
    }

    public BlockingQueue<Runnable> getQueueTask() {
        return queueTask;
    }

    private boolean tryRemove() { // - Проверка возможности заврешиться
        synchronized (countActiveWorkers) {
            if (countActiveWorkers.get() <= corePoolSize) {
                return false;
            }
            synchronized (countSpare) {
                if (countSpare.get() > minSpareThreads) {
                    return false;
                }
            }
            countActiveWorkers.decrementAndGet();
        }
        logger.info("[Worker] " + Thread.currentThread().getName() + " idle timeout, stopping");
        Thread.currentThread().interrupt();
        return true;
    }

    private void remove(Runnable task) {
        while (!isShutdownNow.get()) {
            task = queueTask.poll();
            if (task == null) {
                break;
            }
            task.run();
        }
        try {
            mainLock.lock();
            workers.remove(this);
        } finally {
            mainLock.unlock();
        }

        queueTask.clear();
        logger.info("[Worker] " + Thread.currentThread().getName() + " terminated");
    }

    @Override
    public void run() {
        Runnable task = null;
        logger.info("[" + Thread.currentThread().getName() + "] - start");
        try {
            while (!Thread.currentThread().isInterrupted()) {
                boolean timed = countActiveWorkers.get() > corePoolSize;
                task = timed ? queueTask.poll(keepAliveTime, timeUnit) :
                        queueTask.take();
                if (task != null) {
                    logger.info("[Worker] " + Thread.currentThread().getName() +
                            " execute - " + task);
                    countSpare.getAndDecrement();
                    task.run();
                    countSpare.getAndIncrement();
                } else {
                    if (tryRemove()) {
                        break;
                    }
                }
            }
        } catch (InterruptedException e) {
            logger.info("[Worker] " + Thread.currentThread().getName() + " Threadpool is shutdown");
        } finally {
            remove(task);
        }
    }
}
