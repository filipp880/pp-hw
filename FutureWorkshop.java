import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class FutureWorkshop {

    public interface Task<T> {
        T run();
    }

    public interface Promise<T> {
        T get() throws InterruptedException;
        void complete(T value);
        Future<T> toFuture();
    }

    public static final class SimplePromise<T> implements Promise<T>, Future<T> {
        private T value;
        private boolean completed = false;

        @Override
        public synchronized T get() throws InterruptedException {
            while (!completed) {
                wait();
            }
            return value;
        }

        @Override
        public synchronized void complete(T value) {
            this.value = value;
            completed = true;
            notifyAll();
        }

        @Override
        public synchronized boolean isComplete() {
            return completed;
        }

        @Override
        public Future<T> toFuture() {
            return this;
        }

        @Override
        public T await() throws InterruptedException {
            return get();
        }
    }

    public interface Future<T> {
        T await() throws InterruptedException;
        boolean isComplete();

        static <T> Future<T> apply(final Task<T> task, Executor executor) {
            final SimplePromise<T> promise = new SimplePromise<T>();
            executor.execute(new Runnable() {
                @Override
                public void run() {
                    T result = task.run();
                    promise.complete(result);
                }
            });
            return promise.toFuture();
        }
    }

    public static void main(String[] args) throws InterruptedException {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Integer> future = Future.apply(new Task<Integer>() {
                @Override
                public Integer run() {
                    return 20 + 22;
                }
            }, executor);

            System.out.println("Задача запущена");
            System.out.println("Результат: " + future.await());
            System.out.println("Готово: " + future.isComplete());

            Promise<String> promise = new SimplePromise<String>();
            Future<String> message = promise.toFuture();
            promise.complete("Готово");
            System.out.println(message.await());
        } finally {
            executor.shutdown();
        }
    }
}
