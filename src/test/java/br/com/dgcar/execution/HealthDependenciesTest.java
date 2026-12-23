package br.com.dgcar.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.mongodb.client.MongoClients;
import com.rabbitmq.client.ConnectionFactory;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class HealthDependenciesTest {
    @Container
    static final GenericContainer<?> mongo = new GenericContainer<>("mongo:7.0")
            .withExposedPorts(27017)
            .waitingFor(Wait.forListeningPort());

    @Container
    static final GenericContainer<?> rabbit = new GenericContainer<>("rabbitmq:3.13-alpine")
            .withEnv("RABBITMQ_DEFAULT_USER", "testuser")
            .withEnv("RABBITMQ_DEFAULT_PASS", "testpass")
            .withExposedPorts(5672)
            .waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n", 1));

    @Test
    void prontidaoConfereMongoRabbitExchangesEFilas() throws Exception {
        var rabbitFactory = new ConnectionFactory();
        rabbitFactory.setUri("amqp://testuser:testpass@" + rabbit.getHost() + ":" + rabbit.getMappedPort(5672));
        try (var connection = rabbitFactory.newConnection();
                var channel = connection.createChannel();
                var mongoClient = MongoClients.create(
                        "mongodb://" + mongo.getHost() + ":" + mongo.getMappedPort(27017) + "/?directConnection=true")) {
            channel.exchangeDeclare("dgcar.comandos.v1", "topic", true);
            channel.exchangeDeclare("dgcar.eventos.v1", "topic", true);
            List.of("execution.diagnostico.comandos.v2", "execution.execucao.comandos.v2",
                    "execution.interrupcao.comandos.v1", "execution.pausa.comandos.v1")
                    .forEach(fila -> declararFila(channel, fila));

            try (var health = HealthServer.iniciar(0, () -> true,
                    mongoClient.getDatabase("health_execution"), rabbitFactory)) {
                assertEquals(200, status(health));
                channel.queueDelete("execution.pausa.comandos.v1");
                assertEquals(503, status(health));
            }
        }
    }

    private static void declararFila(com.rabbitmq.client.Channel channel, String fila) {
        try {
            channel.queueDeclare(fila, true, false, false, null);
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static int status(HealthServer health) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + health.porta() + "/ready")).GET().build();
        return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
    }
}
