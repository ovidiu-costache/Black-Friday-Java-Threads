import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;

public class Tema1 {
    public static void main(String[] args) throws IOException, InterruptedException {
        if (args.length != 2) {
            throw new IllegalArgumentException("Usage: java Tema1 <input_folder> <P>");
        }

        loadOrderWorkers(Path.of(args[0]), Integer.parseInt(args[1]));
    }

    static List<OrderWorker> loadOrderWorkers(Path inputFolder, int maxThreads)
            throws IOException, InterruptedException {
        if (maxThreads < 1) {
            throw new IllegalArgumentException("P must be positive");
        }

        Path ordersFile = inputFolder.resolve("orders.txt");
        Path productsFile = inputFolder.resolve("order_products.txt");
        long fileSize = Files.size(ordersFile);
        int workerCount = Math.min(maxThreads, Runtime.getRuntime().availableProcessors());
        List<OrderWorker> workers = new ArrayList<>(workerCount);
        List<Thread> threads = new ArrayList<>(workerCount);
        CyclicBarrier partitionBarrier = new CyclicBarrier(workerCount,
                () -> assignOrderRanges(workers, fileSize));

        for (int i = 0; i < workerCount; i++) {
            long startOffset = fileSize * i / workerCount;
            long endOffset = fileSize * (i + 1) / workerCount;
            OrderWorker worker = new OrderWorker(ordersFile, productsFile, startOffset, endOffset,
                    fileSize, partitionBarrier);
            workers.add(worker);
            threads.add(new Thread(worker, "order-worker-" + i));
        }

        for (Thread thread : threads) {
            thread.start();
        }

        try {
            for (Thread thread : threads) {
                thread.join();
            }
        } catch (InterruptedException exception) {
            for (Thread thread : threads) {
                thread.interrupt();
            }
            Thread.currentThread().interrupt();
            throw exception;
        }

        for (OrderWorker worker : workers) {
            if (worker.failure != null) {
                throw worker.failure;
            }
        }
        return workers;
    }

    private static void assignOrderRanges(List<OrderWorker> workers, long fileSize) {
        if (fileSize == 0) {
            return;
        }

        List<Long> lineStarts = new ArrayList<>();
        lineStarts.add(0L);
        for (OrderWorker worker : workers) {
            if (worker.failure != null) {
                return;
            }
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
}
