import java.util.Scanner;

public class Main {

    static class Barrier {
        int n;
        private int arrived = 0;
        private int generation = 0;

        public synchronized void await() throws InterruptedException {
            int myGen = generation;
            arrived++;

            if (arrived == n) {
                arrived = 0;
                generation++;
                notifyAll();
                return;
            }

            while (myGen == generation) {
                wait();
            }
        }
    }

    public static void main(String[] args) throws InterruptedException {
        Scanner sc = new Scanner(System.in);
        System.out.print("Введите количество студентов (n): ");
        int n = sc.nextInt();

        Barrier barrier = new Barrier();
        barrier.n = n;

        for (int i = 1; i <= n; i++) {
            final int id = i;
            new Thread(() -> {
                System.out.println("Студент " + id + " заснул");
                try {
                    barrier.await();
                    System.out.println("Студент " + id + " проснулся");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }).start();
        }
    }
}