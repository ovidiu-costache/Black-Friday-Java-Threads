import java.io.IOException;

class WarehouseWorker implements Runnable {
    private final WarehouseTaskQueue tasks;
    private final ShipmentWriter productOutput;
    private final LoadingRamp ramp;
    private final ShipmentStatistics statistics;

    WarehouseWorker(WarehouseTaskQueue tasks, ShipmentWriter productOutput,
                    LoadingRamp ramp, ShipmentStatistics statistics) {
        this.tasks = tasks;
        this.productOutput = productOutput;
        this.ramp = ramp;
        this.statistics = statistics;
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
        } catch (InterruptedException | IOException exception) {
            exception.printStackTrace();
        }
    }
}
