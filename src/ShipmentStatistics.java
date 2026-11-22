import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RecursiveTask;
import java.util.concurrent.TimeUnit;

final class ShipmentStatistics {
    private static final int TOP_PRODUCT_COUNT = 5;
    private static final int MIN_PRODUCTS_PER_TASK = 256;
    private static final Comparator<Map.Entry<String, Long>> REPORT_ORDER =
            Comparator.<Map.Entry<String, Long>>comparingLong(Map.Entry::getValue)
                    .reversed().thenComparing(Map.Entry::getKey);

    private final long[] shippedOrders = new long[Order.Tier.values().length];
    private final long[] shippedProducts = new long[Order.Tier.values().length];
    private final int[] completedTrips = new int[Order.Tier.values().length];
    private final ArrayList<String> shippedProductIds = new ArrayList<>();

    synchronized void recordOrder(Order.Tier tier) {
        shippedOrders[tier.ordinal()]++;
    }

    synchronized void recordProduct(Order.Tier tier, String productId) {
        shippedProductIds.add(productId);
        shippedProducts[tier.ordinal()]++;
    }

    void recordCompletedTrips(Order.Tier tier, int count) {
        completedTrips[tier.ordinal()] = count;
    }

    // Submit the final calculations after all shipping workers have joined
    void writeOutputs(int parallelism) throws IOException {
        // The maximum includes replacement workers, and tasks only depend on their children
        try (ForkJoinPool pool = new ForkJoinPool(parallelism,
                ForkJoinPool.defaultForkJoinWorkerThreadFactory, null, false, parallelism,
                parallelism, 0, null, 60, TimeUnit.SECONDS)) {
            String statistics = pool.submit(this::buildStatistics).join();
            Files.writeString(Path.of("stats_out.txt"), statistics);

            String report = pool.submit(() -> buildProductReport(parallelism)).join();
            Files.writeString(Path.of("raport_out.txt"), report);
        }
    }

    private String buildStatistics() {
        StringBuilder statistics = new StringBuilder();
        for (Order.Tier tier : Order.Tier.values()) {
            int index = tier.ordinal();
            statistics.append(tier).append(',').append(shippedOrders[index]).append(',')
                    .append(shippedProducts[index]).append(',').append(completedTrips[index])
                    .append('\n');
        }
        return statistics.toString();
    }

    private String buildProductReport(int parallelism) {
        int productCount = shippedProductIds.size();
        int batchSize = Math.max(MIN_PRODUCTS_PER_TASK, productCount / parallelism / 4);

        Map<String, Long> frequencies =
                new FrequencyTask(shippedProductIds, 0, productCount, batchSize).invoke();
        List<Map.Entry<String, Long>> rankedProducts = new ArrayList<>(frequencies.entrySet());
        rankedProducts.sort(REPORT_ORDER);

        StringBuilder report = new StringBuilder();
        int resultCount = Math.min(TOP_PRODUCT_COUNT, rankedProducts.size());
        for (int i = 0; i < resultCount; i++) {
            Map.Entry<String, Long> product = rankedProducts.get(i);
            report.append(product.getKey()).append(',').append(product.getValue()).append('\n');
        }
        return report.toString();
    }

    private static final class FrequencyTask extends RecursiveTask<Map<String, Long>> {
        private static final long serialVersionUID = 1L;

        private final ArrayList<String> productIds;
        private final int start;
        private final int end;
        private final int batchSize;

        FrequencyTask(ArrayList<String> productIds, int start, int end, int batchSize) {
            this.productIds = productIds;
            this.start = start;
            this.end = end;
            this.batchSize = batchSize;
        }

        @Override
        protected Map<String, Long> compute() {
            int size = end - start;
            if (size <= batchSize) {
                Map<String, Long> frequencies = new HashMap<>();
                for (int i = start; i < end; i++) {
                    frequencies.merge(productIds.get(i), 1L, Long::sum);
                }
                return frequencies;
            }

            int middle = start + size / 2;
            FrequencyTask left = new FrequencyTask(productIds, start, middle, batchSize);
            left.fork();
            Map<String, Long> frequencies =
                    new FrequencyTask(productIds, middle, end, batchSize).compute();
            left.join().forEach((productId, count) -> frequencies.merge(productId, count, Long::sum));
            return frequencies;
        }
    }
}
