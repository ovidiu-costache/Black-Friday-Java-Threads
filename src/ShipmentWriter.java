import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

final class ShipmentWriter implements AutoCloseable {
    private final BufferedWriter writer;

    ShipmentWriter(Path path) throws IOException {
        writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8);
    }

    synchronized void writeShipped(String shipment) throws IOException, InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }

        writer.write(shipment + ",shipped\n");
        writer.flush();
    }

    @Override
    public void close() throws IOException {
        writer.close();
    }
}
