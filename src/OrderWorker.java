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

class OrderWorker implements Runnable {
    private final Path ordersFile;
    private final Path productsFile;
    private final long startOffset;
    private final long endOffset;
    private final long fileSize;
    private final CyclicBarrier partitionBarrier;

    final List<Long> lineStartsFound = new ArrayList<>();
    final List<Order> orders = new ArrayList<>();
    final Map<String, List<String>> productsByOrder = new HashMap<>();
    long readOffset;
    int orderCount;
    IOException failure;

    OrderWorker(Path ordersFile, Path productsFile, long startOffset, long endOffset, long fileSize,
                CyclicBarrier partitionBarrier) {
        this.ordersFile = ordersFile;
        this.productsFile = productsFile;
        this.startOffset = startOffset;
        this.endOffset = endOffset;
        this.fileSize = fileSize;
        this.partitionBarrier = partitionBarrier;
    }

    @Override
    public void run() {
        try {
            findLineStarts();
        } catch (IOException exception) {
            failure = exception;
        }

        // Reach the barrier even if the scan fails
        try {
            partitionBarrier.await();
            if (orderCount > 0) {
                readAssignedOrders();
                indexAssignedProducts();
                validateProductCounts();
            }
        } catch (IOException exception) {
            failure = exception;
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            failure = new IOException("Order worker was interrupted", exception);
        } catch (BrokenBarrierException exception) {
            failure = new IOException("Order partitioning was interrupted", exception);
        }
    }

    private void findLineStarts() throws IOException {
        if (startOffset == endOffset) {
            return;
        }

        try (FileInputStream input = new FileInputStream(ordersFile.toFile());
             BufferedInputStream buffer = new BufferedInputStream(input)) {
            input.getChannel().position(startOffset);
            for (long offset = startOffset; offset < endOffset; offset++) {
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

    private void readAssignedOrders() throws IOException {
        try (FileInputStream input = new FileInputStream(ordersFile.toFile());
             BufferedReader reader = new BufferedReader(
                     new InputStreamReader(input, StandardCharsets.UTF_8))) {
            input.getChannel().position(readOffset);
            for (int i = 0; i < orderCount; i++) {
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
            return new Order(fields[0], Integer.parseInt(fields[1]),
                    Order.Tier.valueOf(fields[2]));
        } catch (IllegalArgumentException exception) {
            throw new IOException("Invalid order line: " + line, exception);
        }
    }
}
