import java.util.concurrent.ExecutionException;

public class praktikaDZ9 {

    interface myFuture<T> {
        T get() throws InterruptedException, ExecutionException;
        boolean isDone();
    }

    static class myPromise<T> {
        private T value;
        private Exception error;
        private boolean done;

        private final myFuture<T> future = new myFuture<T>() {
            public T get() throws InterruptedException, ExecutionException {
                synchronized (myPromise.this) {
                    while (!done) {
                        myPromise.this.wait();
                    }
                    if (error != null) {
                        throw new ExecutionException(error);
                    }
                    return value;
                }
            }

            public boolean isDone() {
                synchronized (myPromise.this) {
                    return done;
                }
            }
        };

        public myFuture<T> getFuture() {
            return future;
        }

        public synchronized void setValue(T v) {
            if (done) {
                throw new IllegalStateException();
            }
            value = v;
            done = true;
            notifyAll();
        }

        public synchronized void setException(Exception e) {
            if (done) {
                throw new IllegalStateException();
            }
            error = e;
            done = true;
            notifyAll();
        }
    }

    public static void main(String[] args) throws Exception {
        myPromise<Integer> promise = new myPromise<>();
        myFuture<Integer> future = promise.getFuture();

        new Thread(() -> {
            try {
                System.out.println("Студент решает задачу");
                Thread.sleep(500);
                promise.setValue(5);
                System.out.println("Студент решил задачу");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                promise.setException(e);
            }
        })
                .start();

        System.out.println("Преподаватель ждет");
        int result = future.get();
        System.out.println("Оценка: " + result);
    }
}