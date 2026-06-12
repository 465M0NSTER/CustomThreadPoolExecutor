import java.util.concurrent.TimeUnit;

public class Test {

    // - Тест 1
    public static void test_1() {
        CustomThreadPoolExecutor customThreadPoolExecutor = new CustomThreadPoolExecutor(2,
                4, 5, TimeUnit.SECONDS, 5, 1);
        Runnable runnable = new Runnable() {
            @Override
            public void run() {
                try {
                    System.out.println(Thread.currentThread().getName() + " - Начал выполнять задачу");
                    Thread.sleep(2000);
                    System.out.println(Thread.currentThread().getName() + " - Закончил выполнять задачу");
                } catch (InterruptedException e) {
                    System.out.println(Thread.currentThread().getName() + " - Поток аварийно заврешил работу");
                }
            }
        };
        CustomExexutor exexutor = customThreadPoolExecutor;
        for (int i = 0; i < 5; i++) {
            exexutor.execute(runnable);
        }
        try {
            Thread.sleep(10000);
        } catch (InterruptedException e) {
            System.out.println("Main - Прерван сон");
        }
        exexutor.shutdown();
    }

    // - Тест 2
    public static void test_2() {
        Runnable runnable = new Runnable() {
            @Override
            public void run() {
                int j = 0;
                for (int i = 0; i < 100; i++) {
                    j = j + i;
                }
                System.out.println(Thread.currentThread().getName() + "- Задачу выполни. Переменная j = " + j);
            }
        };
        CustomThreadPoolExecutor customThreadPoolExecutor = new CustomThreadPoolExecutor(3,
                100, 60, TimeUnit.SECONDS, 20, 1);

        for (int i = 0; i < 1000; i++) {
            customThreadPoolExecutor.execute(runnable);
        }

        customThreadPoolExecutor.shutdown();

        for (int i = 0; i < 5; i++) {
            customThreadPoolExecutor.execute(runnable);
        }
    }

    // - Тест 3
    public static void test_3() {
        Runnable runnable = new Runnable() {
            @Override
            public void run() {
                int j = 0;
                for (int i = 0; i < 100; i++) {
                    j = j + i;
                }
                System.out.println(Thread.currentThread().getName() + "- Задачу выполни. Переменная j = " + j);
            }
        };
        CustomThreadPoolExecutor customThreadPoolExecutor = new CustomThreadPoolExecutor(2,
                10, 60, TimeUnit.SECONDS, 5, 1);
        CustomExexutor exexutor = customThreadPoolExecutor;
        for (int i = 0; i < 1000; i++) {
            exexutor.execute(runnable);
        }
        exexutor.shutdown();
    }
}
