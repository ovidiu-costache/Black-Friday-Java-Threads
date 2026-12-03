import java.io.IOException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Consumer;

class WarehouseWorker implements Runnable {
    private final LinkedBlockingQueue<ProductTask> tasks;
    private final ShipmentWriter productOutput;
    private final LoadingRamp ramp;
    private final ShipmentStatistics statistics;
    private final Consumer<Throwable> reportFailure;

    WarehouseWorker(LinkedBlockingQueue<ProductTask> tasks, ShipmentWriter productOutput,
                    LoadingRamp ramp, ShipmentStatistics statistics,
                    Consumer<Throwable> reportFailure) {
        this.tasks = tasks;
        this.productOutput = productOutput;
        this.ramp = ramp;
        this.statistics = statistics;
        this.reportFailure = reportFailure;
    }

    @Override
    public void run() {
        try {
            while (true) {
                ProductTask task = tasks.take();

                if (task == ProductTask.STOP) {
                    return;
                }

                // Prepare the shipping label as the dummy processing step
                String shippingLabel = task.order().id() + "," + task.productId();

                productOutput.writeShipped(shippingLabel);

                ramp.put(task);

                statistics.recordProduct(task.order().tier(), task.productId());

                task.completion().release();
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            reportFailure.accept(exception);
        } catch (IOException | RuntimeException | Error failure) {
            reportFailure.accept(failure);
        }
    }
}
