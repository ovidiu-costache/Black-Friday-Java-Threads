final class CourierWorker implements Runnable {
    private final LoadingRamp ramp;

    CourierWorker(LoadingRamp ramp) {
        this.ramp = ramp;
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
            exception.printStackTrace();
        }
    }
}
