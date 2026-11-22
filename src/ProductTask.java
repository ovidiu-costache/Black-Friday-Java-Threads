import java.util.concurrent.Semaphore;

record ProductTask(Order order, String productId, Semaphore completion) {
    static final ProductTask STOP = new ProductTask(null, null, null);
}
