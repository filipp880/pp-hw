import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

/*
ДЗ 7: семафор с парковкой потоков.

Семафор — счётчик разрешений. acquire забирает одно или ждёт, release возвращает.
Владельца нет: release может звать любой поток и сколько угодно раз.
Внутри только AtomicInteger, ConcurrentLinkedQueue и LockSupport.
Никаких synchronized, ReentrantLock, AQS и java.util.concurrent.Semaphore.

Ждём через park, а не крутимся в цикле. При release будим всех: разрешение достанется
тому, кто первым сделает CAS, остальные проснутся, проверят счётчик и уснут снова.
Interrupt ожидание не отменяет — статус запоминается и восстанавливается после захвата
(контракт как в ДЗ 6).

JDK 17+. Запуск:
java SemaphoreWorkshop.java basic|single|limit|stress|interrupt|demo [ms]|all
*/
public class SemaphoreWorkshop {

    static final class ParkedSemaphore {

        private final AtomicInteger permits;
        private final ConcurrentLinkedQueue<Thread> waiters = new ConcurrentLinkedQueue<>();

        ParkedSemaphore(int permits) {
            if (permits < 0) throw new IllegalArgumentException("permits < 0");
            this.permits = new AtomicInteger(permits);
        }

        // точное значение только в покое, под нагрузкой это снимок момента
        int availablePermits() {
            return permits.get();
        }

        boolean tryAcquire() {
            return take();
        }

        void acquire() {
            Thread current = Thread.currentThread();

            if (take()) return; // повезло, разрешение было свободно

            waiters.add(current);
            boolean interrupted = false;
            try {
                while (!take()) {
                    // флаг надо снять, иначе park будет возвращаться сразу
                    if (Thread.interrupted()) interrupted = true;
                    LockSupport.park(this);
                }
            } finally {
                // стоишь в очереди только пока ждёшь
                waiters.remove(current);
                if (interrupted) current.interrupt();
            }
        }

        void release() {
            permits.incrementAndGet();
            // сначала счётчик, потом пробуждение — проснувшийся должен увидеть разрешение
            for (Thread t : waiters) {
                LockSupport.unpark(t);
            }
        }

        // CAS повторяется только если счётчик успел изменить другой поток, это не ожидание
        private boolean take() {
            while (true) {
                int p = permits.get();
                if (p <= 0) return false;
                if (permits.compareAndSet(p, p - 1)) return true;
            }
        }
    }

    // ===== Обвязка тестов =====

    private static final long TIMEOUT_MS = 15_000;

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static Thread launch(String name, AtomicReference<Throwable> failure, Runnable action) {
        Thread t = new Thread(() -> {
            try { action.run(); }
            catch (Throwable e) { failure.compareAndSet(null, e); }
        }, name);
        t.setDaemon(true);
        t.start();
        return t;
    }

    private static void joinAll(List<Thread> threads, AtomicReference<Throwable> failure)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS);
        for (Thread t : threads) {
            while (t.isAlive() && failure.get() == null) {
                long left = deadline - System.nanoTime();
                if (left <= 0) throw new AssertionError("Таймаут: проверьте протокол ожидания");
                t.join(Math.min(100, Math.max(1, TimeUnit.NANOSECONDS.toMillis(left))));
            }
            if (failure.get() != null) throw new AssertionError("Ошибка в рабочем потоке", failure.get());
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(TIMEOUT_MS, TimeUnit.MILLISECONDS))
                throw new AssertionError("Таймаут сигнала");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Обвязка прервана", e);
        }
    }

    // Счётчик разрешений и release из чужого потока.
    private static void basicTest() throws Exception {
        ParkedSemaphore s = new ParkedSemaphore(2);
        require(s.availablePermits() == 2, "Стартовые разрешения");
        s.acquire();
        s.acquire();
        require(s.availablePermits() == 0, "Разрешения не кончились");
        require(!s.tryAcquire(), "Выдано лишнее разрешение");
        s.release();
        s.release();
        s.release();
        require(s.availablePermits() == 3, "release не должен ограничиваться начальным числом");

        ParkedSemaphore zero = new ParkedSemaphore(0);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread stranger = launch("stranger", failure, zero::release);
        joinAll(List.of(stranger), failure);
        require(zero.availablePermits() == 1, "Чужой release должен работать");
        zero.acquire();
        require(zero.availablePermits() == 0, "Учёт разрешений");
        System.out.println("OK: учёт разрешений и release из другого потока");
    }

    // Одно разрешение — это мьютекс: обычный счётчик без атомиков.
    private static void singleTest() throws Exception {
        ParkedSemaphore s = new ParkedSemaphore(1);
        long[] counter = {0};
        AtomicInteger inside = new AtomicInteger();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch start = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<>();
        int threadCount = 4;
        int iterations = 5_000;

        for (int i = 0; i < threadCount; i++) {
            threads.add(launch("single-" + i, failure, () -> {
                await(start);
                for (int j = 0; j < iterations; j++) {
                    s.acquire();
                    try {
                        require(inside.incrementAndGet() == 1, "Внутри больше одного потока");
                        try {
                            long old = counter[0];
                            if ((j & 255) == 0) Thread.yield();
                            counter[0] = old + 1;
                        } finally { inside.decrementAndGet(); }
                    } finally { s.release(); }
                }
            }));
        }
        start.countDown();
        joinAll(threads, failure);
        require(counter[0] == (long) threadCount * iterations, "Потеря обновлений");
        require(s.availablePermits() == 1, "Разрешение не вернулось");
        System.out.println("OK: 1 разрешение = мьютекс, счётчик=" + counter[0]);
    }

    // k потоков обязаны войти одновременно, k+1 обязан ждать.
    private static void limitTest() throws Exception {
        int k = 3;
        ParkedSemaphore s = new ParkedSemaphore(k);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch inside = new CountDownLatch(k);
        CountDownLatch letGo = new CountDownLatch(1);
        List<Thread> holders = new ArrayList<>();

        for (int i = 0; i < k; i++) {
            holders.add(launch("holder-" + i, failure, () -> {
                s.acquire();
                try {
                    inside.countDown();
                    await(letGo); // держим разрешение до команды координатора
                } finally { s.release(); }
            }));
        }
        await(inside);
        require(s.availablePermits() == 0, "k разрешений должны быть разобраны");

        CountDownLatch extraIn = new CountDownLatch(1);
        Thread extra = launch("extra", failure, () -> {
            s.acquire();
            try { extraIn.countDown(); }
            finally { s.release(); }
        });
        require(!extraIn.await(100, TimeUnit.MILLISECONDS), "Внутри оказалось больше k потоков");

        letGo.countDown();
        joinAll(holders, failure);
        joinAll(List.of(extra), failure);
        require(extraIn.getCount() == 0, "Освобождённое разрешение не досталось ожидающему");
        require(s.availablePermits() == k, "Разрешения не вернулись");
        System.out.println("OK: ровно " + k + " потока внутри, лишний ждёт");
    }

    // Много потоков на k разрешений: ни превышения, ни утечки.
    private static void stressTest() throws Exception {
        int k = 3;
        int threadCount = 6;
        int iterations = 3_000;
        ParkedSemaphore s = new ParkedSemaphore(k);
        AtomicInteger inside = new AtomicInteger();
        AtomicInteger max = new AtomicInteger();
        AtomicLong total = new AtomicLong();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch start = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<>();

        for (int i = 0; i < threadCount; i++) {
            threads.add(launch("stress-" + i, failure, () -> {
                await(start);
                for (int j = 0; j < iterations; j++) {
                    s.acquire();
                    try {
                        int now = inside.incrementAndGet();
                        try {
                            require(now <= k, "Внутри больше " + k + " потоков");
                            max.accumulateAndGet(now, Math::max);
                            if ((j & 127) == 0) Thread.yield();
                            total.incrementAndGet();
                        } finally { inside.decrementAndGet(); }
                    } finally { s.release(); }
                }
            }));
        }
        start.countDown();
        joinAll(threads, failure);
        require(total.get() == (long) threadCount * iterations, "Потерянные захваты");
        require(s.availablePermits() == k, "Утечка разрешений");
        System.out.println("OK: " + total.get() + " захватов, максимум внутри=" + max.get()
                + " при " + k + " разрешениях");
    }

    private static void interruptTest() throws Exception {
        ParkedSemaphore s = new ParkedSemaphore(1);
        s.acquire();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch attempting = new CountDownLatch(1);
        CountDownLatch acquired = new CountDownLatch(1);

        Thread waiter = launch("interrupted-waiter", failure, () -> {
            attempting.countDown();
            s.acquire();
            try {
                require(Thread.currentThread().isInterrupted(), "Статус interrupt потерян");
                acquired.countDown();
            } finally { s.release(); }
        });
        await(attempting);
        waiter.interrupt();
        require(!acquired.await(100, TimeUnit.MILLISECONDS), "Захват без разрешения");
        s.release();
        joinAll(List.of(waiter), failure);
        require(acquired.getCount() == 0, "Ожидающий не получил разрешение");
        require(s.availablePermits() == 1, "Разрешение потеряно");
        System.out.println("OK: interrupt не отменил ожидание, статус сохранён");
    }

    private record WaitResult(long wallNanos, long cpuNanos) {}

    // Показываем, что ожидающий именно спит, а не жжёт процессор.
    private static void demo(long millis) throws Exception {
        require(millis >= 50 && millis <= 3000, "Длительность: от 50 до 3000 ms");
        ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        boolean cpuOk = bean.isCurrentThreadCpuTimeSupported();
        if (cpuOk && !bean.isThreadCpuTimeEnabled()) {
            try { bean.setThreadCpuTimeEnabled(true); }
            catch (UnsupportedOperationException | SecurityException e) { cpuOk = false; }
        }
        final boolean measureCpu = cpuOk && bean.isThreadCpuTimeEnabled();

        ParkedSemaphore s = new ParkedSemaphore(0);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicReference<WaitResult> result = new AtomicReference<>();
        CountDownLatch ready = new CountDownLatch(1);

        Thread waiter = launch("demo-waiter", failure, () -> {
            long cpuStart = measureCpu ? bean.getCurrentThreadCpuTime() : -1;
            long start = System.nanoTime();
            ready.countDown();
            s.acquire();
            try {
                long wall = System.nanoTime() - start;
                long cpuEnd = measureCpu ? bean.getCurrentThreadCpuTime() : -1;
                result.set(new WaitResult(wall,
                        cpuStart >= 0 && cpuEnd >= 0 ? cpuEnd - cpuStart : -1));
            } finally { s.release(); }
        });
        await(ready);
        try { Thread.sleep(millis); }
        finally { s.release(); }
        joinAll(List.of(waiter), failure);

        WaitResult r = result.get();
        String cpu = r.cpuNanos() < 0 ? "недоступно" : String.format("%.2f ms", r.cpuNanos() / 1e6);
        System.out.printf("Ожидающий прождал %.2f ms, CPU потратил %s%n", r.wallNanos() / 1e6, cpu);
        System.out.println("Wall time есть, CPU почти нет — значит парковка, а не busywait.");
    }

    public static void main(String[] args) throws Exception {
        String command = args.length == 0 ? "help" : args[0];
        switch (command) {
            case "help" -> {
                System.out.println("java SemaphoreWorkshop.java basic|single|limit|stress|interrupt|all");
                System.out.println("java SemaphoreWorkshop.java demo [50..3000 ms]");
            }
            case "demo" -> demo(args.length > 1 ? Long.parseLong(args[1]) : 500);
            case "basic" -> basicTest();
            case "single" -> singleTest();
            case "limit" -> limitTest();
            case "stress" -> stressTest();
            case "interrupt" -> interruptTest();
            case "all" -> {
                for (String step : new String[] {"basic", "single", "limit", "stress", "interrupt"}) {
                    System.out.println("=== " + step + " ===");
                    main(new String[] {step});
                }
            }
            default -> throw new IllegalArgumentException("Неизвестная команда: " + command);
        }
    }
}