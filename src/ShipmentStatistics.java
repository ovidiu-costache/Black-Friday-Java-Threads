import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RecursiveTask;
import java.util.concurrent.TimeUnit;

final class ShipmentStatistics {
    private static final int TOP_PRODUCT_COUNT = 5;
    private static final int MIN_PRODUCTS_PER_TASK = 256;

    // Sort by frequency descending, then by product ID alphabetically
    private static final Comparator<Map.Entry<String, Long>> REPORT_ORDER =
            new Comparator<Map.Entry<String, Long>>() {
                @Override
                public int compare(Map.Entry<String, Long> first, Map.Entry<String, Long> second) {
                    int comparison = Long.compare(second.getValue(), first.getValue());

                    if (comparison != 0) {
                        return comparison;
                    }

                    return first.getKey().compareTo(second.getKey());
                }
            };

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

    // Calculate statistics and report using ForkJoinPool workers
    void writeOutputs(int parallelism) throws IOException {
        try (ForkJoinPool pool = new ForkJoinPool(
                parallelism,
                ForkJoinPool.defaultForkJoinWorkerThreadFactory,
                null, false, parallelism,
                parallelism, 0, null, 60, TimeUnit.SECONDS)) {

            RecursiveTask<String> statisticsTask = new RecursiveTask<String>() {
                @Override
                protected String compute() {
                    return buildStatistics();
                }
            };

            String statisticsText = pool.invoke(statisticsTask);
            Files.writeString(Path.of("stats_out.txt"), statisticsText);

            RecursiveTask<String> reportTask = new RecursiveTask<String>() {
                @Override
                protected String compute() {
                    return buildProductReport(parallelism);
                }
            };

            String reportText = pool.invoke(reportTask);
            Files.writeString(Path.of("raport_out.txt"), reportText);
        }
    }

    private String buildStatistics() {
        StringBuilder result = new StringBuilder();

        for (Order.Tier tier : Order.Tier.values()) {
            int index = tier.ordinal();

            result.append(tier).append(",");
            result.append(shippedOrders[index]).append(",");
            result.append(shippedProducts[index]).append(",");
            result.append(completedTrips[index]).append("\n");
        }

        return result.toString();
    }

    private String buildProductReport(int parallelism) {
        int productCount = shippedProductIds.size();
        int batchSize = Math.max(MIN_PRODUCTS_PER_TASK, productCount / parallelism / 4);

        FrequencyTask task = new FrequencyTask(shippedProductIds, 0, productCount, batchSize);
        Map<String, Long> frequencies = task.invoke();

        List<Map.Entry<String, Long>> rankedProducts = new ArrayList<>(frequencies.entrySet());
        rankedProducts.sort(REPORT_ORDER);

        StringBuilder report = new StringBuilder();
        int resultCount = Math.min(TOP_PRODUCT_COUNT, rankedProducts.size());

        for (int i = 0; i < resultCount; i++) {
            Map.Entry<String, Long> product = rankedProducts.get(i);

            report.append(product.getKey()).append(",");
            report.append(product.getValue()).append("\n");
        }

        return report.toString();
    }
}
