final class CourierWorker implements Runnable {
    private final LoadingRamp ramp;

    CourierWorker(LoadingRamp ramp) {
        this.ramp = ramp;
    }

    @Override
    public void run() {
        try {
            LoadingRamp.Trip trip;
            while ((trip = ramp.takeTrip()) != null) {
                ramp.finishTrip(trip);
            }
        } catch (InterruptedException exception) {
            // Cancel the ramp so producers and the coordinator can also exit
            ramp.abort(exception);
            Thread.currentThread().interrupt();
        }
    }
}
