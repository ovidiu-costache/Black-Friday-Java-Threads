import java.util.ArrayDeque;
import java.util.Deque;

final class WarehouseTaskQueue {
    private final Deque<ProductTask> tasks = new ArrayDeque<>();
    private boolean closed;

    synchronized void add(ProductTask task) {
        if (closed) {
            throw new IllegalStateException("Warehouse task queue is closed");
        }

        tasks.addLast(task);
        notifyAll();
    }

    synchronized ProductTask take() throws InterruptedException {
        while (tasks.isEmpty() && !closed) {
            wait();
        }

        // An empty closed queue has no more work
        return tasks.pollFirst();
    }

    synchronized void close() {
        closed = true;
        notifyAll();
    }

    synchronized void abort() {
        tasks.clear();
        closed = true;
        notifyAll();
    }
}
