import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

/*
Барьер для n потоков: первые n - 1 ждут, последний будит всех.
Используем атомарный счётчик, очередь и парковку потоков.
Готовые CyclicBarrier, Phaser, Semaphore и synchronized не используем.

Барьер рассчитан на одну группу из n потоков. Каждый поток вызывает await()
ровно один раз на каждом этапе. После этого барьер можно использовать снова.
Если один из участников не придёт, остальные продолжат ждать.
interrupt не отменяет ожидание, а его статус сохраняется.

Запуск на JDK 17+: java BarrierWorkshop.java
*/
public class BarrierWorkshop {

    static final class ParkedBarrier {

        private final int parties;
        private volatile Round round = new Round();

        // У каждого этапа свой счётчик, очередь и признак завершения.
        private static final class Round {
            final AtomicInteger arrived = new AtomicInteger(0);
            final ConcurrentLinkedQueue<Thread> waiters = new ConcurrentLinkedQueue<>();
            volatile boolean opened = false;
        }

        ParkedBarrier(int parties) {
            if (parties <= 0) {
                throw new IllegalArgumentException("Число потоков должно быть больше нуля");
            }
            this.parties = parties;
        }

        void await() {
            Thread current = Thread.currentThread();
            Round currentRound = round;

            // Сначала записываем поток в очередь, потом считаем его пришедшим.
            // Поэтому последний участник увидит всех, кого нужно разбудить.
            currentRound.waiters.add(current);
            int count = currentRound.arrived.incrementAndGet();

            if (count == parties) {
                // Последний поток готовит новый этап и открывает текущий.
                // Старые участники продолжают проверять именно currentRound.
                round = new Round();
                currentRound.opened = true;

                for (Thread waiter : currentRound.waiters) {
                    if (waiter != current) {
                        LockSupport.unpark(waiter);
                    }
                }
                return;
            }

            boolean interrupted = false;
            while (!currentRound.opened) {
                // Снимаем флаг, иначе park будет сразу возвращаться без ожидания.
                if (Thread.interrupted()) {
                    interrupted = true;
                }

                // Поток спит, а не тратит процессор на постоянную проверку.
                // Если unpark уже был вызван, следующий park сразу вернётся.
                LockSupport.park(this);
                // park может вернуться и без unpark, поэтому проверяем условие в цикле.
            }

            if (interrupted) {
                current.interrupt();
            }
        }
    }

    public static void main(String[] args) throws InterruptedException {
        int threadCount = 3;
        ParkedBarrier barrier = new ParkedBarrier(threadCount);
        Thread[] threads = new Thread[threadCount];

        for (int i = 0; i < threadCount; i++) {
            threads[i] = new Thread(() -> {
                for (int stage = 1; stage <= 2; stage++) {
                    String name = Thread.currentThread().getName();
                    System.out.println(name + ": подошёл к барьеру, этап " + stage);

                    barrier.await();

                    System.out.println(name + ": прошёл барьер, этап " + stage);
                }
            }, "Поток-" + (i + 1));
            threads[i].start();
        }

        for (Thread thread : threads) {
            thread.join();
        }
        System.out.println("Все потоки завершили работу");
    }
}
