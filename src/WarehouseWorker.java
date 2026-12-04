import java.io.IOException;

class WarehouseWorker implements Runnable {
    private final WarehouseTaskQueue tasks;
    private final ShipmentWriter productOutput;
    private final LoadingRamp ramp;
    private final ShipmentStatistics statistics;
    private final WorkerFailure workerFailure;

    WarehouseWorker(WarehouseTaskQueue tasks, ShipmentWriter productOutput,
                    LoadingRamp ramp, ShipmentStatistics statistics,
                    WorkerFailure workerFailure) {
        this.tasks = tasks;
        this.productOutput = productOutput;
        this.ramp = ramp;
        this.statistics = statistics;
        this.workerFailure = workerFailure;
    }

    @Override
    public void run() {
        try {
            while (true) {
                ProductTask task = tasks.take();

                if (task == null) {
                    return;
                }

                // Prepare the shipping label as the dummy processing step
                String shippingLabel = task.order().id() + "," + task.productId();

                productOutput.writeShipped(shippingLabel);

                ramp.put(task);

                statistics.recordProduct(task.order().tier(), task.productId());

                task.completion().release();
            }
        } catch (InterruptedException | IOException | RuntimeException | Error failure) {
            workerFailure.report(failure);
        }
    }
}
