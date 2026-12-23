package br.com.dgcar.execution.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.execution.domain.ItemDiagnostico;
import com.mongodb.client.MongoClients;
import com.rabbitmq.client.ConnectionFactory;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class DiagnosticoIntegracaoTest {
    @Container static final GenericContainer<?> mongo=new GenericContainer<>("mongo:7.0").withExposedPorts(27017).waitingFor(Wait.forListeningPort());
    @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
    @Test void comandoTransportaPermissaoDeDiagnosticoSemItens()throws Exception{
        try(var cliente=MongoClients.create("mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true")){
            var repo=new MongoDiagnosticoRepository(cliente.getDatabase("diagnostico_sem_itens"));var factory=new ConnectionFactory();factory.setHost(rabbit.getHost());factory.setPort(rabbit.getMappedPort(5672));factory.setUsername("testuser");factory.setPassword("testpass");UUID op=UUID.randomUUID(),mensagem=UUID.randomUUID(),saga=UUID.randomUUID(),os=UUID.randomUUID();
            String comando="{\"messageId\":\""+mensagem+"\",\"type\":\"SolicitarDiagnostico\",\"version\":2,\"occurredAt\":\"2026-01-01T00:00:00Z\",\"correlationId\":\"c\",\"sagaId\":\""+saga+"\",\"osId\":\""+os+"\",\"payload\":{\"operationId\":\""+op+"\",\"permiteSemItens\":true}}";
            try(var conexao=factory.newConnection();var canal=conexao.createChannel()){
                ConsumidorDiagnosticoRabbit.declarar(canal);canal.exchangeDeclare(PublicadorDiagnosticoRabbit.EXCHANGE,"topic",true);String fila=canal.queueDeclare().getQueue();canal.queueBind(fila,PublicadorDiagnosticoRabbit.EXCHANGE,PublicadorDiagnosticoRabbit.ROTA);
                canal.basicPublish(ConsumidorDiagnosticoRabbit.EXCHANGE,ConsumidorDiagnosticoRabbit.ROTA,null,comando.getBytes(StandardCharsets.UTF_8));assertTrue(new ConsumidorDiagnosticoRabbit(factory,repo,5000).consumirUm());
                assertTrue(repo.registrar(op,UUID.randomUUID(),"Diagnóstico",List.of()));assertTrue(new PublicadorDiagnosticoRabbit(repo,factory,5000).publicarUm());var evento=canal.basicGet(fila,true);assertNotNull(evento);assertTrue(new com.fasterxml.jackson.databind.ObjectMapper().readTree(evento.getBody()).path("payload").path("itens").isEmpty());
                assertThrows(IllegalArgumentException.class,()->repo.solicitar(op,mensagem,saga,os,"c",false));
            }
        }
    }
    @Test void solicitaConcluiEPublicaSemPerderIntencao()throws Exception{
        String uri="mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true";
        try(var cliente=MongoClients.create(uri)) {
            var banco=cliente.getDatabase("execution_test");var repo=new MongoDiagnosticoRepository(banco);
            var factory=new ConnectionFactory();factory.setHost(rabbit.getHost());factory.setPort(rabbit.getMappedPort(5672));factory.setUsername("testuser");factory.setPassword("testpass");
            UUID op=UUID.randomUUID(),msg=UUID.randomUUID(),saga=UUID.randomUUID(),os=UUID.randomUUID(),resultado=UUID.randomUUID();
            String comando="""
                {"messageId":"%s","type":"SolicitarDiagnostico","version":2,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"teste","sagaId":"%s","osId":"%s","payload":{"operationId":"%s"}}
                """.formatted(msg,saga,os,op);
            try(var c=factory.newConnection();var canal=c.createChannel()) {
                ConsumidorDiagnosticoRabbit.declarar(canal);canal.exchangeDeclare(PublicadorDiagnosticoRabbit.EXCHANGE,"topic",true);
                var consumidor=new ConsumidorDiagnosticoRabbit(factory,repo,5000);
                canal.basicPublish(ConsumidorDiagnosticoRabbit.EXCHANGE,ConsumidorDiagnosticoRabbit.ROTA,null,comando.getBytes(StandardCharsets.UTF_8));
                canal.basicPublish(ConsumidorDiagnosticoRabbit.EXCHANGE,ConsumidorDiagnosticoRabbit.ROTA,null,comando.getBytes(StandardCharsets.UTF_8));
                assertTrue(consumidor.consumirUm());assertTrue(consumidor.consumirUm());assertEquals(1,banco.getCollection("diagnosticos").countDocuments());
                String conflito=comando.replace(os.toString(),UUID.randomUUID().toString());
                canal.basicPublish(ConsumidorDiagnosticoRabbit.EXCHANGE,ConsumidorDiagnosticoRabbit.ROTA,null,conflito.getBytes(StandardCharsets.UTF_8));
                assertTrue(consumidor.consumirUm());assertNotNull(canal.basicGet(ConsumidorDiagnosticoRabbit.FALHAS,true));
                var itens=List.of(new ItemDiagnostico(ItemDiagnostico.Tipo.PECA,1,2));
                assertTrue(repo.registrar(op,resultado,"Substituir filtro",itens));assertFalse(repo.registrar(op,resultado,"Substituir filtro",itens));
                assertThrows(IllegalArgumentException.class,()->repo.registrar(op,resultado,"Outro resultado",itens));
                assertNotNull(repo.pendente());var publicador=new PublicadorDiagnosticoRabbit(repo,factory,5000);
                assertThrows(java.io.IOException.class,publicador::publicarUm);assertNotNull(repo.pendente());
                var fila=canal.queueDeclare().getQueue();canal.queueBind(fila,PublicadorDiagnosticoRabbit.EXCHANGE,PublicadorDiagnosticoRabbit.ROTA);
                assertTrue(publicador.publicarUm());var resposta=canal.basicGet(fila,true);assertNotNull(resposta);
                String corpo=new String(resposta.getBody(),StandardCharsets.UTF_8);assertTrue(corpo.contains(resultado.toString()));assertTrue(corpo.contains(os.toString()));
                assertFalse(corpo.contains("precoUnitario"));assertFalse(publicador.publicarUm());
            }
        }
    }
    @Test void resultadosConcorrentesNaoSubstituemResultadoConfirmado()throws Exception{
        try(var cliente=MongoClients.create("mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true")){
            var repo=new MongoDiagnosticoRepository(cliente.getDatabase("execution_concorrencia"));var op=UUID.randomUUID();repo.solicitar(op,UUID.randomUUID(),UUID.randomUUID(),UUID.randomUUID(),"c");
            var pool=Executors.newFixedThreadPool(2);var partida=new CountDownLatch(1);var itens=List.of(new ItemDiagnostico(ItemDiagnostico.Tipo.SERVICO,2,1));
            try{java.util.concurrent.Callable<Boolean> tentativa=()->{partida.await();try{return repo.registrar(op,UUID.randomUUID(),"Diagnóstico",itens);}catch(IllegalArgumentException e){return false;}};
                var a=pool.submit(tentativa);var b=pool.submit(tentativa);partida.countDown();assertNotEquals(a.get(),b.get());
            }finally{pool.shutdownNow();}
        }
    }
}
