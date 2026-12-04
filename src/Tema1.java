import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;

public class Tema1 {
    public static void main(String[] args)
            throws IOException, InterruptedException, BrokenBarrierException {
        if (args.length != 2) {
            throw new IllegalArgumentException("Expected 2 arguments: input folder and number of threads.");
        }

        run(Path.of(args[0]), Integer.parseInt(args[1]));
    }

    private static void run(Path inputFolder, int maxThreads)
            throws IOException, InterruptedException, BrokenBarrierException {
        if (maxThreads < 1) {
            throw new IllegalArgumentException("P must be positive");
        }

        Path ordersFile = inputFolder.resolve("orders.txt");
        Path productsFile = inputFolder.resolve("order_products.txt");

        long fileSize = Files.size(ordersFile);
        int workerCount = Math.min(maxThreads, Runtime.getRuntime().availableProcessors());
        ShipmentStatistics statistics = new ShipmentStatistics();

        try (ShipmentWriter orderOutput = new ShipmentWriter(Path.of("orders_out.txt"));
             ShipmentWriter productOutput = new ShipmentWriter(Path.of("order_products_out.txt"))) {
            shipOrders(ordersFile, productsFile, fileSize, workerCount, orderOutput, productOutput, statistics);
        }

        statistics.writeOutputs(workerCount);
    }

    private static void shipOrders(Path ordersFile, Path productsFile, long fileSize,
                                   int workerCount, ShipmentWriter orderOutput,
                                   ShipmentWriter productOutput,
                                   ShipmentStatistics statistics)
            throws InterruptedException, BrokenBarrierException {
        List<OrderWorker> workers = new ArrayList<>(workerCount);

        List<Thread> orderThreads = new ArrayList<>(workerCount);
        List<Thread> warehouseThreads = new ArrayList<>(workerCount);
        List<Thread> courierThreads = new ArrayList<>(workerCount);

        WarehouseTaskQueue warehouseTasks = new WarehouseTaskQueue();
        LoadingRamp ramp = new LoadingRamp();

        Runnable partitionAction = new Runnable() {
            @Override
            public void run() {
                assignOrderRanges(workers, fileSize);
            }
        };

        CyclicBarrier partitionBarrier = new CyclicBarrier(workerCount, partitionAction);

        // Main also waits at the wave barrier
        CyclicBarrier waveBarrier = new CyclicBarrier(workerCount + 1);

        for (int i = 0; i < workerCount; i++) {
            long startByte = i * fileSize / workerCount;
            long endByte = (i + 1) * fileSize / workerCount;

            OrderWorker orderWorker = new OrderWorker(
                    ordersFile, productsFile, startByte, endByte,
                    fileSize, partitionBarrier, waveBarrier,
                    warehouseTasks, orderOutput, statistics
            );

            Thread orderThread = new Thread(orderWorker, "order-worker-" + i);

            workers.add(orderWorker);
            orderThreads.add(orderThread);

            WarehouseWorker warehouseWorker = new WarehouseWorker(warehouseTasks, productOutput, ramp, statistics);

            Thread warehouseThread = new Thread(warehouseWorker, "warehouse-worker-" + i);
            warehouseThreads.add(warehouseThread);

            CourierWorker courierWorker = new CourierWorker(ramp);

            Thread courierThread = new Thread(courierWorker, "courier-worker-" + i);
            courierThreads.add(courierThread);
        }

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

            finishWave(wave, tiers, ramp, statistics);

            // Let the agents continue once main has finished this wave
            waveBarrier.await();
        }

        ramp.shutdown();

        joinWorkers(orderThreads);

        // No agent can enqueue more work after this point
        warehouseTasks.close();

        joinWorkers(warehouseThreads);
        joinWorkers(courierThreads);
    }

    private static void finishWave(int wave, Order.Tier[] tiers, LoadingRamp ramp,
                                   ShipmentStatistics statistics) throws InterruptedException {
        ramp.closeProduction();

        int trips = ramp.awaitWaveCompletion();
        statistics.recordCompletedTrips(tiers[wave], trips);

        if (wave + 1 < tiers.length) {
            ramp.openWave(tiers[wave + 1]);
        }
    }

    private static void joinWorkers(List<Thread> threads) throws InterruptedException {
        for (Thread thread : threads) {
            thread.join();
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
