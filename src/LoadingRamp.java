import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

final class LoadingRamp {
    private static final int RAMP_CAPACITY = 20;
    private static final int VAN_CAPACITY = 10;

    private final Deque<ProductTask> products = new ArrayDeque<>(RAMP_CAPACITY);
    private final Set<Trip> activeTrips = new HashSet<>();

    private Order.Tier currentTier;
    private boolean productionOpen;
    private boolean stopped;
    private InterruptedException interruption;
    private int completedTrips;

    synchronized void openWave(Order.Tier tier) {
        checkRunning();
        checkWaveComplete();

        currentTier = Objects.requireNonNull(tier);
        productionOpen = true;
        completedTrips = 0;
    }

    synchronized void put(ProductTask product) throws InterruptedException {
        Order.Tier tier = product.order().tier();

        while (true) {
            checkRunning();

            if (!productionOpen || tier != currentTier) {
                throw new IllegalStateException("Product does not belong to an open wave");
            }

            if (products.size() < RAMP_CAPACITY) {
                break;
            }

            wait();
        }

        products.addLast(product);
        notifyAll();
    }

    synchronized void closeProduction() {
        checkRunning();

        if (!productionOpen) {
            throw new IllegalStateException("No wave is open for production");
        }

        productionOpen = false;
        notifyAll();
    }

    synchronized Trip takeTrip() throws InterruptedException {
        while (!stopped) {
            boolean fullBatch = products.size() >= VAN_CAPACITY;
            boolean partialBatch = !productionOpen && !products.isEmpty();

            if (fullBatch || partialBatch) {
                break;
            }

            wait();
        }

        if (Thread.interrupted()) {
            throw new InterruptedException();
        }

        if (stopped) {
            return null;
        }

        // Take up to 10 products for one trip
        int batchSize = Math.min(products.size(), VAN_CAPACITY);
        List<ProductTask> batch = new ArrayList<>(batchSize);

        for (int i = 0; i < batchSize; i++) {
            batch.add(products.removeFirst());
        }

        Trip trip = new Trip(batch);
        activeTrips.add(trip);

        notifyAll();

        return trip;
    }

    synchronized void finishTrip(Trip trip) {
        if (!activeTrips.remove(trip)) {
            throw new IllegalStateException("Trip is not active on this ramp");
        }

        completedTrips++;
        notifyAll();
    }

    synchronized int awaitWaveCompletion() throws InterruptedException {
        if (currentTier == null || productionOpen) {
            throw new IllegalStateException("Close production before waiting for the wave");
        }

        while (!stopped && !isWaveComplete()) {
            wait();
        }

        checkRunning();

        return completedTrips;
    }

    synchronized void shutdown() {
        checkRunning();
        checkWaveComplete();

        stopped = true;
        notifyAll();
    }

    synchronized void abort(InterruptedException cause) {
        if (!stopped) {
            interruption = cause;
            stopped = true;
            products.clear();
            notifyAll();
        }
    }

    private boolean isWaveComplete() {
        if (productionOpen) {
            return false;
        }

        if (!products.isEmpty()) {
            return false;
        }

        if (!activeTrips.isEmpty()) {
            return false;
        }

        return true;
    }

    private void checkWaveComplete() {
        if (!isWaveComplete()) {
            throw new IllegalStateException("The current wave is not complete");
        }
    }

    private void checkRunning() {
        if (stopped) {
            throw new IllegalStateException("Loading ramp is stopped", interruption);
        }
    }
}
