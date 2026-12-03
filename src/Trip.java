import java.util.List;

final class Trip {
    private final List<ProductTask> products;

    Trip(List<ProductTask> products) {
        this.products = List.copyOf(products);
    }

    List<ProductTask> products() {
        return products;
    }
}
