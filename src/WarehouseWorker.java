import java.util.concurrent.LinkedBlockingQueue;

class WarehouseWorker implements Runnable {
    private final LinkedBlockingQueue<ProductTask> tasks;

    WarehouseWorker(LinkedBlockingQueue<ProductTask> tasks) {
        this.tasks = tasks;
    }

    @Override
    public void run() {
        try {
            while (true) {
                ProductTask task = tasks.take();
                if (task == ProductTask.STOP) {
                    return;
                }
                throw new IllegalStateException("Product processing requires a loading ramp");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }
}
