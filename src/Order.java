record Order(String id, int productCount, Tier tier) {
    enum Tier {
        EXPRESS, STANDARD, ECONOMY
    }
}
