package br.com.dgcar.execution.adapter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mongodb.client.MongoClients;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class MongoExecucaoConsultaTest {
    @Container
    static final GenericContainer<?> mongo = new GenericContainer<>("mongo:7.0")
            .withExposedPorts(27017)
            .waitingFor(Wait.forListeningPort());

    @Test
    void consultasDeFilaEPorOrdemUsamCursorEResponsavelAtual() throws Exception {
        try (var cliente = MongoClients.create(uri())) {
            var repo = new MongoExecucaoRepository(cliente.getDatabase("consulta_execucoes"));
            assertThrows(MongoExecucaoRepository.NaoEncontrada.class,
                    () -> repo.consultarResponsavel(UUID.randomUUID()));
            var os = UUID.randomUUID();
            var primeira = UUID.randomUUID();
            var segunda = UUID.randomUUID();
            aceitarPublicar(repo, primeira, os);
            aceitarPublicar(repo, segunda, os);

            var operador = UUID.randomUUID();
            var chave = UUID.randomUUID();
            assertTrue(repo.atribuirResponsavel(primeira, chave, operador, "Mecânico A"));
            assertFalse(repo.atribuirResponsavel(primeira, chave, operador, "Mecânico A"));
            assertEquals("Mecânico A", repo.consultarResponsavel(primeira).nome());
            assertTrue(repo.atribuirResponsavel(segunda, UUID.randomUUID(), UUID.randomUUID(), "Mecânico B"));
            assertTrue(java.util.Set.of("Mecânico A", "Mecânico B").contains(repo.consultarNomeMaisRecente(os)));
            assertThrows(MongoExecucaoRepository.Conflito.class,
                    () -> repo.atribuirResponsavel(primeira, chave, UUID.randomUUID(), "Mecânico B"));
            assertThrows(IllegalArgumentException.class,
                    () -> repo.atribuirResponsavel(primeira, UUID.randomUUID(), operador, " nome inválido"));

            var todasDaOrdem = repo.listarPorOs(os, null);
            assertEquals(2, todasDaOrdem.execucoes().size());
            assertFalse(todasDaOrdem.haMais());
            var depoisDaPrimeira = repo.listarPorOs(os, todasDaOrdem.execucoes().get(0).operacaoId());
            assertEquals(1, depoisDaPrimeira.execucoes().size());
            assertTrue(repo.listarPorOs(UUID.randomUUID(), null).execucoes().isEmpty());

            var fila = repo.fila(null);
            assertEquals(2, fila.execucoes().size());
            assertTrue(fila.execucoes().stream().anyMatch(item -> item.mecanicoNome() != null));
            var filaSeguinte = repo.fila(fila.execucoes().get(0).operacaoId());
            assertEquals(1, filaSeguinte.execucoes().size());
            assertThrows(IllegalArgumentException.class, () -> repo.fila(UUID.randomUUID()));
        }
    }

    private String uri() {
        return "mongodb://" + mongo.getHost() + ":" + mongo.getMappedPort(27017) + "/?directConnection=true";
    }

    private static void aceitarPublicar(MongoExecucaoRepository repo, UUID operacao, UUID os) {
        assertTrue(repo.aceitar(operacao, UUID.randomUUID(), UUID.randomUUID(), os,
                1, 1, null, "correlacao-" + operacao));
        var pendente = repo.pendente();
        assertTrue(repo.marcarPublicado(operacao.toString(), pendente.get("outbox", org.bson.Document.class).getString("id")));
    }
}
