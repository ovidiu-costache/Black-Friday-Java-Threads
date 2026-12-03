import java.util.concurrent.Semaphore;

record ProductTask(Order order, String productId, Semaphore completion) {
}
