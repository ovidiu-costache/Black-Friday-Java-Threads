import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.EOFException;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;

class OrderWorker implements Runnable {
    private final Path ordersFile;
    private final Path productsFile;
    private final long startOffset;
    private final long endOffset;
    private final long fileSize;
    private final CyclicBarrier partitionBarrier;
    private final CyclicBarrier waveBarrier;
    private final LinkedBlockingQueue<ProductTask> warehouseTasks;
    private final ShipmentWriter orderOutput;
    private final ShipmentStatistics statistics;
    private final Consumer<Throwable> reportFailure;

    final List<Long> lineStartsFound = new ArrayList<>();
    final List<Order> orders = new ArrayList<>();
    final Map<String, List<String>> productsByOrder = new HashMap<>();
    long readOffset;
    int orderCount;

    OrderWorker(Path ordersFile, Path productsFile, long startOffset, long endOffset, long fileSize,
                CyclicBarrier partitionBarrier, CyclicBarrier waveBarrier,
                LinkedBlockingQueue<ProductTask> warehouseTasks, ShipmentWriter orderOutput,
                ShipmentStatistics statistics, Consumer<Throwable> reportFailure) {
        this.ordersFile = ordersFile;
        this.productsFile = productsFile;
        this.startOffset = startOffset;
        this.endOffset = endOffset;
        this.fileSize = fileSize;
        this.partitionBarrier = partitionBarrier;
        this.waveBarrier = waveBarrier;
        this.warehouseTasks = warehouseTasks;
        this.orderOutput = orderOutput;
        this.statistics = statistics;
        this.reportFailure = reportFailure;
    }

    @Override
    public void run() {
        try {
            findLineStarts();
            partitionBarrier.await();
            if (orderCount > 0) {
                readAssignedOrders();
                indexAssignedProducts();
                validateProductCounts();
            }
            for (Order.Tier tier : Order.Tier.values()) {
                shipOrders(tier);
                waveBarrier.await();
                waveBarrier.await();
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            reportFailure.accept(exception);
        } catch (BrokenBarrierException exception) {
            // The participant that broke the barrier reports the cause
        } catch (IOException | RuntimeException | Error failure) {
            reportFailure.accept(failure);
        }
    }

    private void shipOrders(Order.Tier tier) throws IOException, InterruptedException {
        for (Order order : orders) {
            if (order.tier() != tier || order.productCount() == 0) {
                continue;
            }

            Semaphore completion = new Semaphore(0);
            for (String productId : productsByOrder.get(order.id())) {
                warehouseTasks.put(new ProductTask(order, productId, completion));
            }
            completion.acquire(order.productCount());
            orderOutput.writeShipped(order.id() + "," + order.productCount());
            statistics.recordOrder(tier);
        }
    }

    private void findLineStarts() throws IOException, InterruptedException {
        if (startOffset == endOffset) {
            return;
        }

        try (FileInputStream input = new FileInputStream(ordersFile.toFile());
             BufferedInputStream buffer = new BufferedInputStream(input)) {
            input.getChannel().position(startOffset);
            for (long offset = startOffset; offset < endOffset; offset++) {
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                int value = buffer.read();
                if (value == -1) {
                    throw new EOFException("Order file ended during the scan");
                }
                if (value == '\n' && offset + 1 < fileSize) {
                    lineStartsFound.add(offset + 1);
                }
            }
        }
    }

    private void readAssignedOrders() throws IOException, InterruptedException {
        try (FileInputStream input = new FileInputStream(ordersFile.toFile());
             BufferedReader reader = new BufferedReader(
                     new InputStreamReader(input, StandardCharsets.UTF_8))) {
            input.getChannel().position(readOffset);
            for (int i = 0; i < orderCount; i++) {
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                String line = reader.readLine();
                if (line == null) {
                    throw new EOFException("Order file ended before the assigned range was read");
                }
                orders.add(parseOrder(line));
            }
        }
    }

    private void indexAssignedProducts() throws IOException, InterruptedException {
        for (Order order : orders) {
            if (order.productCount() > 0) {
                productsByOrder.put(order.id(), new ArrayList<>());
            }
        }
        if (productsByOrder.isEmpty()) {
            return;
        }

        try (BufferedReader reader = Files.newBufferedReader(productsFile, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedException();
                }

                int separator = line.indexOf(',');
                if (separator < 0) {
                    throw new IOException("Invalid product line: " + line);
                }

                List<String> products = productsByOrder.get(line.substring(0, separator));
                if (products != null) {
                    products.add(line.substring(separator + 1));
                }
            }
        }
    }

    private void validateProductCounts() throws IOException {
        for (Order order : orders) {
            if (order.productCount() > 0) {
                int actualCount = productsByOrder.get(order.id()).size();
                if (actualCount != order.productCount()) {
                    throw new IOException("Order " + order.id() + " declares "
                            + order.productCount() + " products but has " + actualCount);
                }
            }
        }
    }

    private Order parseOrder(String line) throws IOException {
        String[] fields = line.split(",", -1);
        if (fields.length != 3) {
            throw new IOException("Invalid order line: " + line);
        }

        try {
            int productCount = Integer.parseInt(fields[1]);
            if (productCount < 0) {
                throw new IllegalArgumentException("Product count must be nonnegative");
            }
            return new Order(fields[0], productCount, Order.Tier.valueOf(fields[2]));
        } catch (IllegalArgumentException exception) {
            throw new IOException("Invalid order line: " + line, exception);
        }
    }
}
