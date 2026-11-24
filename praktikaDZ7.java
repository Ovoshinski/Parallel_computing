import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

        public class Main {

            private final AtomicInteger permits = new AtomicInteger(5);
            private final Set<Thread> waiters = ConcurrentHashMap.newKeySet();

            public static void main(String[] args) throws Exception {
                Main sem = new Main();
                for (int i = 0; i < 8; i++) {
                    final int id = i;
                    new Thread(() -> {
                        sem.acquire(1);
                        try {
                            System.out.println("T" + id + " got it, left=" + sem.permits.get());
                            Thread.sleep(300);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        } finally {
                            sem.release(1);
                        }
                    }).start();
                }
            }

            public void acquire(int n) {
                Thread me = Thread.currentThread();
                while (true) {
                    int p = permits.get();
                    while (p - n < 0) {
                        waiters.add(me);
                        p = permits.get();
                        if (p - n >= 0)
                            break;
                        LockSupport.park(this);
                        Thread.interrupted();
                        p = permits.get();
                    }
                    if (permits.compareAndSet(p, p - n)) {
                        waiters.remove(me);
                        return;
                    }
                }
            }

            public void release(int n) {
                permits.addAndGet(n);
                for (Thread t : waiters) {
                    LockSupport.unpark(t);
                }
            }
        }