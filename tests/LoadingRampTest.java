import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public final class LoadingRampTest {
    private static final int[] PRODUCT_COUNTS = {0, 1, 9, 10, 11, 19, 20, 21, 40};
    private static final int[] THREAD_LIMITS = {1, 2, 4};

    public static void main(String[] args) throws Exception {
        for (int repetition = 0; repetition < 10; repetition++) {
            for (int limit : THREAD_LIMITS) {
                verifyWaveCounts(limit);
            }
            verifyFullRamp();
            verifyPartialTripAndWaveCompletion();
            verifyProducerInterruption();
            verifyCoordinatorInterruption();
            verifyCourierInterruption();
        }
        if (args.length == 2) {
            verifyProgramLifecycle(Path.of(args[0]), Path.of(args[1]));
        }
        System.out.println("Passed 270 wave cases and 50 targeted ramp cases");
    }

    private static void verifyWaveCounts(int limit) throws Exception {
        Order.Tier[] tiers = Order.Tier.values();
        for (int offset = 0; offset < PRODUCT_COUNTS.length; offset += tiers.length) {
            LoadingRamp ramp = new LoadingRamp();
            List<Thread> couriers = new ArrayList<>();
            for (int i = 0; i < limit; i++) {
                couriers.add(start(new CourierWorker(ramp, failure -> {
                    throw new AssertionError("Courier failed", failure);
                })::run));
            }
            for (int i = 0; i < tiers.length; i++) {
                int count = PRODUCT_COUNTS[offset + i];
                ramp.openWave(tiers[i]);
                for (int product = 0; product < count; product++) {
                    ramp.put(product(tiers[i]));
                }
                ramp.closeProduction();
                check(ramp.awaitWaveCompletion() == (count + 9) / 10,
                        "Wrong trip count for " + count + " products with P=" + limit);
            }
            ramp.shutdown();
            for (Thread courier : couriers) {
                join(courier);
            }
        }
    }

    private static void verifyFullRamp() throws Exception {
        LoadingRamp ramp = fullRamp();
        ProductTask extra = product(Order.Tier.EXPRESS);
        Thread producer = startWaiting(ramp, () -> ramp.put(extra));
        LoadingRamp.Trip first = ramp.takeTrip();
        check(first.products().size() == 10, "A full ramp must release ten products at once");
        join(producer);
        ramp.closeProduction();
        LoadingRamp.Trip second = ramp.takeTrip();
        LoadingRamp.Trip last = ramp.takeTrip();
        check(second.products().size() == 10, "A full batch must precede the remainder");
        check(last.products().size() == 1 && last.products().getFirst() == extra,
                "The last trip must carry the blocked producer's product");
        ramp.finishTrip(second);
        ramp.finishTrip(last);
        ramp.finishTrip(first);
        check(ramp.awaitWaveCompletion() == 3, "Twenty-one products require three trips");
        ramp.shutdown();
    }

    private static void verifyPartialTripAndWaveCompletion() throws Exception {
        LoadingRamp ramp = new LoadingRamp();
        ramp.openWave(Order.Tier.EXPRESS);
        List<ProductTask> products = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            products.add(product(Order.Tier.EXPRESS));
            ramp.put(products.getLast());
        }
        AtomicReference<LoadingRamp.Trip> first = new AtomicReference<>();
        Thread firstCourier = startWaiting(ramp, () -> first.set(ramp.takeTrip()));
        products.add(product(Order.Tier.EXPRESS));
        ramp.put(products.getLast());
        join(firstCourier);
        check(first.get().products().equals(products), "The first trip must carry all ten products");

        ProductTask remainder = product(Order.Tier.EXPRESS);
        ramp.put(remainder);
        expectIllegalState(() -> ramp.put(product(Order.Tier.STANDARD)));
        AtomicReference<LoadingRamp.Trip> last = new AtomicReference<>();
        Thread lastCourier = startWaiting(ramp, () -> last.set(ramp.takeTrip()));
        ramp.closeProduction();
        join(lastCourier);
        check(last.get().products().equals(List.of(remainder)), "Wrong partial batch");
        AtomicReference<LoadingRamp.Trip> extra = new AtomicReference<>();
        Thread extraCourier = startWaiting(ramp, () -> extra.set(ramp.takeTrip()));

        AtomicReference<Integer> trips = new AtomicReference<>();
        Thread coordinator = startWaiting(ramp, () -> trips.set(ramp.awaitWaveCompletion()));
        ramp.finishTrip(last.get());
        expectIllegalState(() -> ramp.finishTrip(last.get()));
        expectIllegalState(() -> ramp.openWave(Order.Tier.STANDARD));
        expectIllegalState(ramp::shutdown);
        check(coordinator.isAlive(), "Coordinator returned while a trip was active");
        ramp.finishTrip(first.get());
        join(coordinator);
        check(trips.get() == 2, "Coordinator must receive exactly two completed trips");

        ramp.openWave(Order.Tier.STANDARD);
        ramp.closeProduction();
        check(ramp.awaitWaveCompletion() == 0, "An empty wave must have zero trips");
        ramp.shutdown();
        join(extraCourier);
        check(extra.get() == null, "A drained wave must not generate another partial trip");
    }

    private static void verifyProducerInterruption() throws Exception {
        LoadingRamp ramp = fullRamp();
        Thread producer = startWaiting(ramp, () ->
                expectInterrupted(() -> ramp.put(product(Order.Tier.EXPRESS))));
        producer.interrupt();
        join(producer);
        ramp.closeProduction();
        for (int i = 0; i < 2; i++) {
            checkTripSize(ramp, 10);
        }
        check(ramp.awaitWaveCompletion() == 2, "An interrupted producer must leave no extra product");
        ramp.shutdown();
    }

    private static void verifyCoordinatorInterruption() throws Exception {
        LoadingRamp ramp = fullRamp();
        ramp.closeProduction();
        checkTripSize(ramp, 10);
        LoadingRamp.Trip held = ramp.takeTrip();
        Thread coordinator = startWaiting(ramp, () -> expectInterrupted(ramp::awaitWaveCompletion));
        coordinator.interrupt();
        join(coordinator);
        ramp.finishTrip(held);
        check(ramp.awaitWaveCompletion() == 2, "Coordinator interruption must not strand a trip");
        ramp.shutdown();
    }

    private static void verifyCourierInterruption() throws Exception {
        LoadingRamp ramp = fullRamp();
        Thread producer = startWaiting(ramp, () -> expectIllegalState(
                () -> ramp.put(product(Order.Tier.EXPRESS))));
        Thread courier = start(() -> {
            Thread.currentThread().interrupt();
            new CourierWorker(ramp, LoadingRampTest::checkCourierInterrupted).run();
            check(Thread.currentThread().isInterrupted(), "Courier lost its interrupt status");
        });
        join(courier);
        join(producer);
        check(ramp.takeTrip() == null, "Other couriers must stop after ramp cancellation");

        LoadingRamp drainingRamp = fullRamp();
        drainingRamp.closeProduction();
        checkTripSize(drainingRamp, 10);
        LoadingRamp.Trip held = drainingRamp.takeTrip();
        Thread coordinator = startWaiting(drainingRamp, () ->
                expectIllegalState(drainingRamp::awaitWaveCompletion));
        Thread waitingCourier = startWaiting(drainingRamp, () ->
                new CourierWorker(drainingRamp, LoadingRampTest::checkCourierInterrupted).run());
        waitingCourier.interrupt();
        join(waitingCourier);
        join(coordinator);
        drainingRamp.finishTrip(held);
    }

    private static void checkCourierInterrupted(Throwable failure) {
        check(failure instanceof InterruptedException, "Expected a courier interruption");
    }

    private static void verifyProgramLifecycle(Path validInput, Path invalidInput) throws Exception {
        var threads = ManagementFactory.getThreadMXBean();
        Tema1.loadOrderWorkers(validInput, 1, new ShipmentStatistics());
        for (int limit : THREAD_LIMITS) {
            long before = threads.getTotalStartedThreadCount();
            int workers = Tema1.loadOrderWorkers(validInput, limit, new ShipmentStatistics()).size();
            check(workers <= limit && threads.getTotalStartedThreadCount() - before == 3L * workers,
                    "Expected one permanent group per level within the thread limit");
            try {
                Tema1.loadOrderWorkers(invalidInput, limit, new ShipmentStatistics());
                throw new AssertionError("Expected the order validation to fail");
            } catch (IOException expected) {
                check(expected.getMessage().contains(" declares "), "Unexpected input error");
            }
            check(Thread.getAllStackTraces().keySet().stream().noneMatch(thread ->
                            thread.getName().matches("(order|warehouse|courier)-worker-.*")),
                    "A worker survived program shutdown");
        }
        System.out.println("Passed 6 program lifecycle cases");
    }

    private static LoadingRamp fullRamp() throws InterruptedException {
        LoadingRamp ramp = new LoadingRamp();
        ramp.openWave(Order.Tier.EXPRESS);
        for (int i = 0; i < 20; i++) {
            ramp.put(product(Order.Tier.EXPRESS));
        }
        return ramp;
    }

    private static ProductTask product(Order.Tier tier) {
        return new ProductTask(new Order("o_" + tier, 1, tier), "p_duplicate", new Semaphore(0));
    }

    private static void checkTripSize(LoadingRamp ramp, int size) throws InterruptedException {
        LoadingRamp.Trip trip = ramp.takeTrip();
        check(trip.products().size() == size, "Wrong batch size");
        ramp.finishTrip(trip);
    }

    private static Thread startWaiting(LoadingRamp ramp, CheckedAction action) throws Exception {
        Semaphore entered = new Semaphore(0);
        Semaphore exited = new Semaphore(0);
        Thread thread = start(() -> {
            synchronized (ramp) {
                entered.release();
                try {
                    action.run();
                } finally {
                    exited.release();
                }
            }
        });
        check(entered.tryAcquire(5, TimeUnit.SECONDS), "Worker did not reach the ramp");
        synchronized (ramp) {
            // Acquiring the same monitor proves the worker released it in wait
            check(!exited.tryAcquire(), "Expected the ramp operation to block");
        }
        return thread;
    }

    private static Thread start(CheckedAction action) {
        Thread thread = new Thread(() -> {
            try {
                action.run();
            } catch (Throwable failure) {
                failure.printStackTrace();
                System.exit(1);
            }
        });
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private static void join(Thread thread) throws InterruptedException {
        thread.join(5_000);
        check(!thread.isAlive(), "Thread did not terminate");
    }

    private static void expectInterrupted(CheckedAction action) throws Exception {
        try {
            action.run();
            throw new AssertionError("Expected an interruption");
        } catch (InterruptedException expected) {
            // The waiting operation propagated the interruption
        }
    }

    private static void expectIllegalState(CheckedAction action) throws Exception {
        try {
            action.run();
            throw new AssertionError("Expected the ramp to reject the operation");
        } catch (IllegalStateException expected) {
            // The operation was rejected without changing the wave
        }
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    @FunctionalInterface
    private interface CheckedAction {
        void run() throws Exception;
    }
}
