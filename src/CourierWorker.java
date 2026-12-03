import java.util.function.Consumer;

final class CourierWorker implements Runnable {
    private final LoadingRamp ramp;
    private final Consumer<Throwable> reportFailure;

    CourierWorker(LoadingRamp ramp, Consumer<Throwable> reportFailure) {
        this.ramp = ramp;
        this.reportFailure = reportFailure;
    }

    @Override
    public void run() {
        try {
            while (true) {
                Trip trip = ramp.takeTrip();

                if (trip == null) {
                    break;
                }

                ramp.finishTrip(trip);
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            reportFailure.accept(exception);
            ramp.abort(exception);
        } catch (RuntimeException | Error failure) {
            reportFailure.accept(failure);
        }
    }
}
