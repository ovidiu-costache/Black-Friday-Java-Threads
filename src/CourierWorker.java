final class CourierWorker implements Runnable {
    private final LoadingRamp ramp;
    private final WorkerFailure workerFailure;

    CourierWorker(LoadingRamp ramp, WorkerFailure workerFailure) {
        this.ramp = ramp;
        this.workerFailure = workerFailure;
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
        } catch (InterruptedException | RuntimeException | Error failure) {
            workerFailure.report(failure);
        }
    }
}
