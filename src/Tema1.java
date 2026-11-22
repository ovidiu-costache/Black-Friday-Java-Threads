import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.LinkedBlockingQueue;

public class Tema1 {
    public static void main(String[] args) throws IOException, InterruptedException {
        if (args.length != 2) {
            throw new IllegalArgumentException("Usage: java Tema1 <input_folder> <P>");
        }

        run(Path.of(args[0]), Integer.parseInt(args[1]));
    }

    private static void run(Path inputFolder, int maxThreads)
            throws IOException, InterruptedException {
        ShipmentStatistics statistics = new ShipmentStatistics();
        int workerCount = loadOrderWorkers(inputFolder, maxThreads, statistics).size();
        statistics.writeOutputs(workerCount);
    }

    static List<OrderWorker> loadOrderWorkers(Path inputFolder, int maxThreads,
                                             ShipmentStatistics statistics)
            throws IOException, InterruptedException {
        if (maxThreads < 1) {
            throw new IllegalArgumentException("P must be positive");
        }

        Path ordersFile = inputFolder.resolve("orders.txt");
        Path productsFile = inputFolder.resolve("order_products.txt");
        long fileSize = Files.size(ordersFile);
        int workerCount = Math.min(maxThreads, Runtime.getRuntime().availableProcessors());
        try (ShipmentWriter orderOutput = new ShipmentWriter(Path.of("orders_out.txt"));
             ShipmentWriter productOutput = new ShipmentWriter(Path.of("order_products_out.txt"))) {
            return shipOrders(ordersFile, productsFile, fileSize, workerCount, orderOutput,
                    productOutput, statistics);
        }
    }

    private static List<OrderWorker> shipOrders(Path ordersFile, Path productsFile, long fileSize,
                                               int workerCount, ShipmentWriter orderOutput,
                                               ShipmentWriter productOutput,
                                               ShipmentStatistics statistics)
            throws IOException, InterruptedException {
        List<OrderWorker> workers = new ArrayList<>(workerCount);
        List<Thread> orderThreads = new ArrayList<>(workerCount);
        LinkedBlockingQueue<ProductTask> warehouseTasks = new LinkedBlockingQueue<>();
        List<Thread> warehouseThreads = new ArrayList<>(workerCount);
        LoadingRamp ramp = new LoadingRamp();
        List<Thread> courierThreads = new ArrayList<>(workerCount);
        WorkerFailure workerFailure = new WorkerFailure();
        CyclicBarrier partitionBarrier = new CyclicBarrier(workerCount,
                () -> assignOrderRanges(workers, fileSize));
        CyclicBarrier waveBarrier = new CyclicBarrier(workerCount + 1);

        for (int i = 0; i < workerCount; i++) {
            long startOffset = fileSize * i / workerCount;
            long endOffset = fileSize * (i + 1) / workerCount;
            OrderWorker worker = new OrderWorker(ordersFile, productsFile, startOffset, endOffset,
                    fileSize, partitionBarrier, waveBarrier, warehouseTasks, orderOutput,
                    statistics, workerFailure::report);
            workers.add(worker);
            orderThreads.add(new Thread(worker, "order-worker-" + i));
            warehouseThreads.add(new Thread(new WarehouseWorker(warehouseTasks,
                    productOutput, ramp, statistics, workerFailure::report),
                    "warehouse-worker-" + i));
            courierThreads.add(new Thread(new CourierWorker(ramp, workerFailure::report),
                    "courier-worker-" + i));
        }

        boolean finished = false;
        try {
            Order.Tier[] tiers = Order.Tier.values();
            ramp.openWave(tiers[0]);
            courierThreads.forEach(Thread::start);
            warehouseThreads.forEach(Thread::start);
            orderThreads.forEach(Thread::start);

            for (int wave = 0; wave < tiers.length; wave++) {
                // Wait until the agents have written every order in this wave
                waveBarrier.await();
                ramp.closeProduction();
                statistics.recordCompletedTrips(tiers[wave], ramp.awaitWaveCompletion());
                if (wave + 1 < tiers.length) {
                    ramp.openWave(tiers[wave + 1]);
                }
                // Release the agents only after all trips have finished
                waveBarrier.await();
            }

            for (int i = 0; i < warehouseThreads.size(); i++) {
                warehouseTasks.add(ProductTask.STOP);
            }
            ramp.shutdown();
            for (Thread thread : orderThreads) {
                thread.join();
            }
            for (Thread thread : warehouseThreads) {
                thread.join();
            }
            for (Thread thread : courierThreads) {
                thread.join();
            }
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            finished = true;
            return workers;
        } catch (InterruptedException | BrokenBarrierException | RuntimeException exception) {
            Throwable cause = workerFailure.stopReporting();
            if (cause != null) {
                // Consume the wakeup sent by the failed worker
                Thread.interrupted();
                if (cause instanceof IOException ioException) {
                    throw ioException;
                }
                if (cause instanceof Error error) {
                    throw error;
                }
                throw new IOException("Shipping worker failed", cause);
            }
            if (exception instanceof InterruptedException interruption) {
                Thread.currentThread().interrupt();
                throw interruption;
            }
            if (exception instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new IOException("Wave coordination was interrupted", exception);
        } finally {
            if (!finished) {
                workerFailure.stopReporting();
                orderThreads.forEach(Thread::interrupt);
                warehouseThreads.forEach(Thread::interrupt);
                courierThreads.forEach(Thread::interrupt);
                joinCancelledWorkers(orderThreads);
                joinCancelledWorkers(warehouseThreads);
                joinCancelledWorkers(courierThreads);
            }
        }
    }

    private static void joinCancelledWorkers(List<Thread> threads) {
        boolean interrupted = Thread.interrupted();
        for (Thread thread : threads) {
            while (thread.isAlive()) {
                try {
                    thread.join();
                } catch (InterruptedException exception) {
                    interrupted = true;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static void assignOrderRanges(List<OrderWorker> workers, long fileSize) {
        if (fileSize == 0) {
            return;
        }

        List<Long> lineStarts = new ArrayList<>();
        lineStarts.add(0L);
        for (OrderWorker worker : workers) {
            lineStarts.addAll(worker.lineStartsFound);
        }

        int ordersPerWorker = lineStarts.size() / workers.size();
        int remainder = lineStarts.size() % workers.size();
        int firstOrder = 0;
        for (int i = 0; i < workers.size(); i++) {
            int orderCount = ordersPerWorker + (i < remainder ? 1 : 0);
            if (orderCount > 0) {
                OrderWorker worker = workers.get(i);
                worker.readOffset = lineStarts.get(firstOrder);
                worker.orderCount = orderCount;
                firstOrder += orderCount;
            }
        }
    }

    private static final class WorkerFailure {
        private final Thread coordinator = Thread.currentThread();
        private Throwable cause;
        private boolean reportingStopped;

        synchronized void report(Throwable failure) {
            if (!reportingStopped && cause == null) {
                cause = failure;
                coordinator.interrupt();
            }
        }

        synchronized Throwable stopReporting() {
            reportingStopped = true;
            return cause;
        }
    }
}
