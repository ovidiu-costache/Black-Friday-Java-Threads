import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.Semaphore;

final class WorkerFailure {
    private final LoadingRamp ramp;
    private final WarehouseTaskQueue warehouseTasks;
    private final Set<Semaphore> waitingOrders = new HashSet<>();
    private volatile Throwable cause;

    WorkerFailure(LoadingRamp ramp, WarehouseTaskQueue warehouseTasks) {
        this.ramp = ramp;
        this.warehouseTasks = warehouseTasks;
    }

    synchronized void report(Throwable failure) {
        if (cause != null) {
            return;
        }

        cause = failure;
        notifyAll();
        warehouseTasks.abort();
        ramp.abort(failure);

        // One wake-up is enough because agents check cancellation after every permit
        for (Semaphore completion : waitingOrders) {
            completion.release();
        }
    }

    void checkRunning() {
        if (cause != null) {
            throw new IllegalStateException("Shipping cancelled", cause);
        }
    }

    void awaitProducts(Semaphore completion, int count) throws InterruptedException {
        synchronized (this) {
            checkRunning();
            waitingOrders.add(completion);
        }

        try {
            for (int i = 0; i < count; i++) {
                completion.acquire();
                checkRunning();
            }
        } finally {
            synchronized (this) {
                waitingOrders.remove(completion);
            }
        }
    }

    void rethrow() throws IOException, InterruptedException {
        if (cause instanceof IOException exception) {
            throw exception;
        }

        if (cause instanceof InterruptedException exception) {
            throw exception;
        }

        if (cause instanceof Error error) {
            throw error;
        }

        if (cause != null) {
            throw new IOException("Shipping failed", cause);
        }
    }

    // Both barriers share the cancellation monitor so late arrivals cannot miss a failure
    final class Barrier {
        private final int parties;
        private final Runnable action;
        private int arrivals;
        private int generation;

        Barrier(int parties, Runnable action) {
            this.parties = parties;
            this.action = action;
        }

        void await() throws InterruptedException {
            synchronized (WorkerFailure.this) {
                checkRunning();

                int current = generation;
                arrivals++;

                if (arrivals == parties) {
                    if (action != null) {
                        action.run();
                    }

                    arrivals = 0;
                    generation++;

                    WorkerFailure.this.notifyAll();
                } else {
                    while (current == generation && cause == null) {
                        WorkerFailure.this.wait();
                    }
                    
                    checkRunning();
                }
            }
        }
    }
}
