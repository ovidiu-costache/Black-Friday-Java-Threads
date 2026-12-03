import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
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
        WorkerFailure workerFailure = new WorkerFailure(ramp);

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

        WorkerFailure.Barrier partitionBarrier = workerFailure.new Barrier(workerCount, partitionAction);
        WorkerFailure.Barrier waveBarrier = workerFailure.new Barrier(workerCount + 1, null);

        for (int i = 0; i < workerCount; i++) {
            long startByte = i * fileSize / workerCount;
            long endByte = (i + 1) * fileSize / workerCount;

            OrderWorker orderWorker = new OrderWorker(
                    ordersFile, productsFile, startByte, endByte,
                    fileSize, partitionBarrier, waveBarrier,
                    warehouseTasks, orderOutput, statistics,
                    workerFailure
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

            ramp.shutdown();
        } catch (InterruptedException | RuntimeException | Error failure) {
            workerFailure.report(failure);
        } finally {
            joinWorkers(orderThreads, workerFailure);

            // No agent can enqueue more work after this point
            for (int i = 0; i < warehouseThreads.size(); i++) {
                warehouseTasks.add(ProductTask.STOP);
            }

            joinWorkers(warehouseThreads, workerFailure);
            joinWorkers(courierThreads, workerFailure);
        }

        workerFailure.rethrow();

        return workers;
    }

    private static void joinWorkers(List<Thread> threads, WorkerFailure workerFailure) {
        for (Thread thread : threads) {
            while (true) {
                try {
                    thread.join();
                    break;
                } catch (InterruptedException exception) {
                    workerFailure.report(exception);
                }
            }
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
