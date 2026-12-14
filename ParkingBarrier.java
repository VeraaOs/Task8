import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;


public class ParkingBarrier {

    private static final class SpinLock {
        private final AtomicBoolean busy = new AtomicBoolean();

        void lock() {
            while (!busy.compareAndSet(false, true)) {
                Thread.onSpinWait();
            }
        }

        void unlock() {
            busy.set(false);
        }
    }

    private static final class Node {
        final Thread thread;
        volatile boolean released;

        Node(Thread thread) {
            this.thread = thread;
        }
    }

    private final SpinLock spin = new SpinLock();
    private final ArrayDeque<Node> queue = new ArrayDeque<>();
    private final int parties;
    private int waiting;

    public ParkingBarrier(int parties) {
        if (parties < 1) {
            throw new IllegalArgumentException("parties должен быть >= 1");
        }
        this.parties = parties;
    }

    public void await() {
        if (parties == 1) {
            return;
        }

        Node me = new Node(Thread.currentThread());
        List<Thread> wake = new ArrayList<>();
        boolean last = false;

        spin.lock();
        try {
            if (waiting == parties - 1) {
                while (!queue.isEmpty()) {
                    Node node = queue.removeFirst();
                    node.released = true;
                    wake.add(node.thread);
                }
                waiting = 0;
                last = true;
            } else {
                queue.addLast(me);
                waiting++;
            }
        } finally {
            spin.unlock();
        }

        for (Thread t : wake) {
            LockSupport.unpark(t);
        }
        if (last) {
            return;
        }

        boolean wasInterrupted = false;
        while (!me.released) {
            LockSupport.park();
            if (Thread.interrupted()) {
                wasInterrupted = true;
            }
        }
        if (wasInterrupted) {
            Thread.currentThread().interrupt();
        }
    }

    public int getParties() {
        return parties;
    }

    public int getNumberWaiting() {
        spin.lock();
        try {
            return waiting;
        } finally {
            spin.unlock();
        }
    }


    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError(msg);
        }
    }

    private static void round(ParkingBarrier barrier, AtomicInteger passed) throws Exception {
        Thread[] waiters = new Thread[2];
        for (int i = 0; i < waiters.length; i++) {
            waiters[i] = new Thread(() -> {
                barrier.await();
                passed.incrementAndGet();
            });
            waiters[i].start();
        }

        Thread.sleep(300);
        check(passed.get() == 0, "первые n-1 потоков должны блокироваться");
        check(barrier.getNumberWaiting() == 2, "оба потока должны стоять в очереди");

        barrier.await();

        for (Thread t : waiters) {
            t.join(5000);
            check(!t.isAlive(), "ожидающий поток не проснулся");
        }
        check(passed.get() == 2, "после n-го потока должны пройти все");
        check(barrier.getNumberWaiting() == 0, "очередь должна очиститься");
    }

    public static void main(String[] args) throws Exception {
        ParkingBarrier barrier = new ParkingBarrier(3);
        AtomicInteger passed = new AtomicInteger();
        round(barrier, passed);
        System.out.println("OK: двое ждали, третий разбудил обоих");

        barrier = new ParkingBarrier(3);
        passed.set(0);
        round(barrier, passed);
        passed.set(0);
        round(barrier, passed);
        System.out.println("OK: барьер переиспользуется");
    }
}
