final class WorkerFailure {
    private final Thread coordinator = Thread.currentThread();
    private Throwable cause;
    private boolean reportingStopped;

    synchronized void report(Throwable failure) {
        if (!reportingStopped && cause == null) {
            cause = failure;
            coordinator.interrupt();
        }
    }

    synchronized Throwable stopReporting() {
        reportingStopped = true;
        return cause;
    }
}
