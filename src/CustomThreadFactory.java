import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

public class CustomThreadFactory {

    private final AtomicInteger threadNumber = new AtomicInteger(0);
    private final Logger logger;

    public CustomThreadFactory(Logger logger) {
        this.logger = logger;
    }

    public Thread newThread(Runnable r) {
        Thread t = new Thread(r, String.format("MyPool-worker-%d", threadNumber.getAndIncrement()));

        logger.info("[ThreadFactory] Creating new thread: " + t.getName());

        t.setUncaughtExceptionHandler((thread, ex) -> {
            logger.severe("[ThreadFactory] Thread " + thread.getName() + " terminated: " + ex);
        });
        return t;
    }
}

