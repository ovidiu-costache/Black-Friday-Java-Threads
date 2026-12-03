import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.RecursiveTask;

final class FrequencyTask extends RecursiveTask<Map<String, Long>> {
    private static final long serialVersionUID = 1L;

    private final List<String> productIds;
    private final int start;
    private final int end;
    private final int batchSize;

    FrequencyTask(List<String> productIds, int start, int end, int batchSize) {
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
                String productId = productIds.get(i);
                long count = frequencies.getOrDefault(productId, 0L);

                frequencies.put(productId, count + 1);
            }

            return frequencies;
        }

        // Split the work into two smaller tasks
        int middle = start + size / 2;

        FrequencyTask left = new FrequencyTask(productIds, start, middle, batchSize);
        FrequencyTask right = new FrequencyTask(productIds, middle, end, batchSize);

        left.fork();

        Map<String, Long> rightFrequencies = right.compute();
        Map<String, Long> leftFrequencies = left.join();

        // Combine the frequencies from both halves
        for (Map.Entry<String, Long> entry : leftFrequencies.entrySet()) {
            String productId = entry.getKey();
            long count = rightFrequencies.getOrDefault(productId, 0L);

            rightFrequencies.put(productId, count + entry.getValue());
        }

        return rightFrequencies;
    }
}
