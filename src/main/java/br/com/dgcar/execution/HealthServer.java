package br.com.dgcar.execution;

import com.mongodb.client.MongoDatabase;
import com.rabbitmq.client.ConnectionFactory;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BooleanSupplier;
import org.bson.Document;

/** Saúde operacional: vida dos workers e prontidão das dependências. */
final class HealthServer implements AutoCloseable {
    @FunctionalInterface interface Verificacao { boolean verificar() throws Exception; }
    private final HttpServer server;
    private final ExecutorService executor;

    private HealthServer(HttpServer server, ExecutorService executor) { this.server = server; this.executor = executor; }

    static HealthServer iniciar(int port, BooleanSupplier workers, MongoDatabase mongo, ConnectionFactory rabbit) throws IOException {
        Objects.requireNonNull(mongo);
        Objects.requireNonNull(rabbit);
        return iniciar(port, workers, () -> ((Number) mongo.runCommand(new Document("ping", 1)).get("ok")).doubleValue() == 1.0, () -> {
            try (var connection = rabbit.newConnection(); var channel = connection.createChannel()) {
                channel.exchangeDeclarePassive("dgcar.comandos.v1");
                channel.exchangeDeclarePassive("dgcar.eventos.v1");
                for (String queue : List.of("execution.diagnostico.comandos.v2", "execution.execucao.comandos.v2",
                        "execution.interrupcao.comandos.v1", "execution.pausa.comandos.v1")) {
                    channel.queueDeclarePassive(queue);
                }
                return true;
            }
        });
    }

    static HealthServer iniciar(int port, BooleanSupplier workers, Verificacao mongo, Verificacao rabbit) throws IOException {
        Objects.requireNonNull(workers); Objects.requireNonNull(mongo); Objects.requireNonNull(rabbit);
        if (port < 0 || port > 65535) throw new IllegalArgumentException("Porta inválida");
        var server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 8);
        var executor = Executors.newFixedThreadPool(4);
        server.setExecutor(executor);
        server.createContext("/live", ex -> responder(ex, "/live", workers::getAsBoolean));
        server.createContext("/ready", ex -> responder(ex, "/ready", () -> workers.getAsBoolean() && mongo.verificar() && rabbit.verificar()));
        server.start();
        return new HealthServer(server, executor);
    }

    int porta() { return server.getAddress().getPort(); }

    private static void responder(HttpExchange ex, String path, Verificacao check) throws IOException {
        try (ex) {
            if (!path.equals(ex.getRequestURI().getPath())) { ex.sendResponseHeaders(404, -1); return; }
            if (!"GET".equals(ex.getRequestMethod())) { ex.sendResponseHeaders(405, -1); return; }
            boolean ok;
            try { ok = check.verificar(); } catch (Exception e) { ok = false; }
            byte[] body = (ok ? "ok\n" : "indisponivel\n").getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
            ex.sendResponseHeaders(ok ? 200 : 503, body.length);
            ex.getResponseBody().write(body);
        }
    }

    @Override public void close() { server.stop(0); executor.shutdownNow(); }
}
