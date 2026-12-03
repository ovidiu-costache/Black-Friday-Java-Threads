import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Consumer;

public class Tema1 {
    public static void main(String[] args) throws IOException, InterruptedException {
        if (args.length != 2) {
            throw new IllegalArgumentException("Expected 2 arguments: input folder and number of threads.");
        }

        run(Path.of(args[0]), Integer.parseInt(args[1]));
    }

    private static void run(Path inputFolder, int maxThreads) throws IOException, InterruptedException {
        ShipmentStatistics statistics = new ShipmentStatistics();

        int workerCount = loadOrderWorkers(inputFolder, maxThreads, statistics).size();

        statistics.writeOutputs(workerCount);
    }

    static List<OrderWorker> loadOrderWorkers(Path inputFolder, int maxThreads, ShipmentStatistics statistics)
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
            return shipOrders(ordersFile, productsFile, fileSize, workerCount, orderOutput, productOutput, statistics);
        }
    }

    private static List<OrderWorker> shipOrders(Path ordersFile, Path productsFile, long fileSize,
                                               int workerCount, ShipmentWriter orderOutput,
                                               ShipmentWriter productOutput,
                                               ShipmentStatistics statistics)
            throws IOException, InterruptedException {
        List<OrderWorker> workers = new ArrayList<>(workerCount);

        List<Thread> orderThreads = new ArrayList<>(workerCount);
        List<Thread> warehouseThreads = new ArrayList<>(workerCount);
        List<Thread> courierThreads = new ArrayList<>(workerCount);

        LinkedBlockingQueue<ProductTask> warehouseTasks = new LinkedBlockingQueue<>();
        LoadingRamp ramp = new LoadingRamp();
        WorkerFailure workerFailure = new WorkerFailure();

        Consumer<Throwable> failureHandler = new Consumer<Throwable>() {
            @Override
            public void accept(Throwable failure) {
                workerFailure.report(failure);
            }
        };

        Runnable partitionAction = new Runnable() {
            @Override
            public void run() {
                assignOrderRanges(workers, fileSize);
            }
        };

        CyclicBarrier partitionBarrier = new CyclicBarrier(workerCount, partitionAction);
        CyclicBarrier waveBarrier = new CyclicBarrier(workerCount + 1);

        for (int i = 0; i < workerCount; i++) {
            long startByte = i * fileSize / workerCount;
            long endByte = (i + 1) * fileSize / workerCount;

            OrderWorker orderWorker = new OrderWorker(
                    ordersFile, productsFile, startByte, endByte,
                    fileSize, partitionBarrier, waveBarrier,
                    warehouseTasks, orderOutput, statistics,
                    failureHandler
            );

            Thread orderThread = new Thread(orderWorker, "order-worker-" + i);

            workers.add(orderWorker);
            orderThreads.add(orderThread);

            WarehouseWorker warehouseWorker = new WarehouseWorker(
                    warehouseTasks, productOutput, ramp, statistics,
                    failureHandler
            );

            Thread warehouseThread = new Thread(warehouseWorker, "warehouse-worker-" + i);
            warehouseThreads.add(warehouseThread);

            CourierWorker courierWorker = new CourierWorker(ramp, failureHandler);

            Thread courierThread = new Thread(courierWorker, "courier-worker-" + i);
            courierThreads.add(courierThread);
        }

        boolean finished = false;

        try {
            Order.Tier[] tiers = Order.Tier.values();
            ramp.openWave(tiers[0]);

            for (Thread thread : courierThreads) {
                thread.start();
            }

            for (Thread thread : warehouseThreads) {
                thread.start();
            }

            for (Thread thread : orderThreads) {
                thread.start();
            }

            for (int wave = 0; wave < tiers.length; wave++) {
                // Wait until all orders in the current wave are shipped
                waveBarrier.await();

                ramp.closeProduction();

                int trips = ramp.awaitWaveCompletion();
                statistics.recordCompletedTrips(tiers[wave], trips);

                if (wave + 1 < tiers.length) {
                    ramp.openWave(tiers[wave + 1]);
                }

                // Wait until all trips are finished before continuing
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

                for (Thread thread : orderThreads) {
                    thread.interrupt();
                }

                for (Thread thread : warehouseThreads) {
                    thread.interrupt();
                }

                for (Thread thread : courierThreads) {
                    thread.interrupt();
                }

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

        int totalOrders = lineStarts.size();
        int workerCount = workers.size();

        int ordersPerWorker = totalOrders / workerCount;
        int extraOrders = totalOrders % workerCount;

        int firstOrder = 0;

        for (int i = 0; i < workerCount; i++) {
            int orderCount = ordersPerWorker;

            if (i < extraOrders) {
                orderCount++;
            }

            if (orderCount > 0) {
                OrderWorker worker = workers.get(i);

                worker.readOffset = lineStarts.get(firstOrder);
                worker.orderCount = orderCount;

                firstOrder += orderCount;
            }
        }
    }
}
