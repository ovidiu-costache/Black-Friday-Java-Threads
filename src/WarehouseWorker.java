import java.io.IOException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Consumer;

class WarehouseWorker implements Runnable {
    private final LinkedBlockingQueue<ProductTask> tasks;
    private final ShipmentWriter productOutput;
    private final LoadingRamp ramp;
    private final Consumer<Throwable> reportFailure;

    WarehouseWorker(LinkedBlockingQueue<ProductTask> tasks, ShipmentWriter productOutput,
                    LoadingRamp ramp, Consumer<Throwable> reportFailure) {
        this.tasks = tasks;
        this.productOutput = productOutput;
        this.ramp = ramp;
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
