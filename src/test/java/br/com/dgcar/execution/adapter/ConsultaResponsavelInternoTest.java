package br.com.dgcar.execution.adapter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.MongoClients;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class ConsultaResponsavelInternoTest {
    private static final String SEGREDO = "segredo-servico-execution-validacao-local-123";

    @Container
    static final GenericContainer<?> mongo = new GenericContainer<>("mongo:7.0")
            .withExposedPorts(27017)
            .waitingFor(Wait.forListeningPort());

    @Test
    void consultaResponsavelExigeCredencialEDevolveUltimoNomeVinculado() throws Exception {
        try (var cliente = MongoClients.create(uri())) {
            var banco = cliente.getDatabase("responsavel_interno");
            var repo = new MongoExecucaoRepository(banco);
            var operacao = UUID.randomUUID();
            var saga = UUID.randomUUID();
            var os = UUID.randomUUID();
            repo.aceitar(operacao, UUID.randomUUID(), saga, os, 1, 1, null, "correlacao");
            var outbox = repo.pendente().get("outbox", org.bson.Document.class);
            assertTrue(repo.marcarPublicado(operacao.toString(), outbox.getString("id")));
            repo.atribuirResponsavel(operacao, UUID.randomUUID(), UUID.randomUUID(), "Mecânico A");

            try (var api = ApiLocalExecution.iniciar(
                    new MongoDiagnosticoRepository(banco), repo, 0, new CredenciaisTeste().autorizador(), false,
                    "127.0.0.1", SEGREDO)) {
                var http = HttpClient.newHttpClient();
                String path = "/interno/v1/ordens/" + os + "/responsavel";
                assertEquals(401, consultar(http, api, path, null).statusCode());
                assertEquals(401, consultar(http, api, path, "token-invalido").statusCode());
                assertEquals(405, requisitar(http, api, path, SEGREDO, "POST").statusCode());

                var resposta = consultar(http, api, path, SEGREDO);
                assertEquals(200, resposta.statusCode());
                JsonNode json = new ObjectMapper().readTree(resposta.body());
                assertEquals("Mecânico A", json.path("nome").asText());

                assertEquals(400, consultar(http, api, "/interno/v1/ordens/invalido/responsavel", SEGREDO).statusCode());
                assertEquals(404, consultar(http, api, path + "?extra=1", SEGREDO).statusCode());
            }
        }
    }

    private String uri() {
        return "mongodb://" + mongo.getHost() + ":" + mongo.getMappedPort(27017) + "/?directConnection=true";
    }

    private HttpResponse<String> consultar(HttpClient http, ApiLocalExecution api, String path, String segredo)
            throws Exception {
        return requisitar(http, api, path, segredo, "GET");
    }

    private HttpResponse<String> requisitar(
            HttpClient http, ApiLocalExecution api, String path, String segredo, String metodo) throws Exception {
        var builder = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.porta() + path));
        if (segredo != null) builder.header("X-DGCar-Service-Token", segredo);
        HttpRequest request = "GET".equals(metodo)
                ? builder.GET().build()
                : builder.POST(HttpRequest.BodyPublishers.noBody()).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
