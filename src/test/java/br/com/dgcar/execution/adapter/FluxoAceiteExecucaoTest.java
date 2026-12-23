package br.com.dgcar.execution.adapter;
import com.mongodb.client.MongoClients;
import com.rabbitmq.client.ConnectionFactory;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class FluxoAceiteExecucaoTest {
 @Container static final GenericContainer<?> mongo=new GenericContainer<>("mongo:7.0").withExposedPorts(27017).waitingFor(Wait.forListeningPort());
 @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
 @Test void inicializaProcessoEEncerraComDependenciasIsoladas(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)throws Exception{
  var cmd=new java.util.ArrayList<String>();cmd.add(java.nio.file.Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString());
  java.lang.management.ManagementFactory.getRuntimeMXBean().getInputArguments().stream().filter(a->a.startsWith("-javaagent:")&&a.contains("jacoco")).findFirst().ifPresent(a->cmd.add(a.substring(0,a.indexOf('='))+"=destfile="+java.nio.file.Path.of("target","jacoco-processo.exec").toAbsolutePath()+",append=true"));
  cmd.add("-cp");cmd.add(System.getProperty("surefire.test.class.path",System.getProperty("java.class.path")));cmd.add(ExecutionProcessoCobertura.class.getName());
  var saida=dir.resolve("execution.log");var pb=new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(saida.toFile());pb.environment().keySet().removeIf(k->k.startsWith("EXECUTION_"));
  pb.environment().put("EXECUTION_MONGO_URI","mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true");pb.environment().put("EXECUTION_MONGO_DATABASE","runtime_teste");
  pb.environment().put("EXECUTION_RABBIT_URI","amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672));
  var p=pb.start();try{assertTrue(p.waitFor(90,java.util.concurrent.TimeUnit.SECONDS));assertEquals(0,p.exitValue(),new String(java.nio.file.Files.readAllBytes(saida),java.nio.charset.StandardCharsets.ISO_8859_1));assertTrue(new String(java.nio.file.Files.readAllBytes(saida),java.nio.charset.StandardCharsets.ISO_8859_1).contains("Execution: processadores iniciados"));}finally{if(p.isAlive())p.destroyForcibly();}
  pb.environment().remove("EXECUTION_MONGO_URI");p=pb.start();try{assertTrue(p.waitFor(30,java.util.concurrent.TimeUnit.SECONDS));assertEquals(1,p.exitValue());assertTrue(new String(java.nio.file.Files.readAllBytes(saida),java.nio.charset.StandardCharsets.ISO_8859_1).contains("Falha ao iniciar Execution"));}finally{if(p.isAlive())p.destroyForcibly();}
 }
 @Test void aceiteIdempotenteComRetentativaEConflito()throws Exception{
  var f=new ConnectionFactory();f.setHost(rabbit.getHost());f.setPort(rabbit.getMappedPort(5672));f.setUsername("testuser");f.setPassword("testpass");
  try(var mongoClient=MongoClients.create("mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true");var conn=f.newConnection();var canal=conn.createChannel()){
   var db=mongoClient.getDatabase("execution_aceite");var repo=new MongoExecucaoRepository(db);var cons=new ConsumidorExecucaoRabbit(f,repo,5000);var pub=new PublicadorExecucaoRabbit(repo,f,5000);
   ConsumidorExecucaoRabbit.declarar(canal);canal.exchangeDeclare(PublicadorExecucaoRabbit.EXCHANGE,"topic",true);canal.confirmSelect();
   UUID op=UUID.randomUUID(),msg=UUID.randomUUID(),saga=UUID.randomUUID(),os=UUID.randomUUID(),reserva=UUID.randomUUID();String corpo=evento(op,msg,saga,os,reserva);
   enviar(canal,corpo);enviar(canal,corpo);assertTrue(cons.consumirUm());assertTrue(cons.consumirUm());assertEquals(1,db.getCollection("execucoes").countDocuments());
   assertThrows(java.io.IOException.class,pub::publicarUm);assertNotNull(repo.pendente());
   canal.queueDeclare("teste.aceites",true,false,false,null);canal.queueBind("teste.aceites",PublicadorExecucaoRabbit.EXCHANGE,PublicadorExecucaoRabbit.ROTA);
   assertTrue(pub.publicarUm());assertFalse(pub.publicarUm());var resposta=canal.basicGet("teste.aceites",true);assertNotNull(resposta);var json=new com.fasterxml.jackson.databind.ObjectMapper().readTree(resposta.getBody());assertEquals("ExecucaoAceita",json.path("type").asText());assertEquals(msg.toString(),json.path("causationId").asText());assertEquals(reserva.toString(),json.path("payload").path("reservaId").asText());
   enviar(canal,corpo.replace(reserva.toString(),UUID.randomUUID().toString()));assertTrue(cons.consumirUm());assertNotNull(canal.basicGet(ConsumidorExecucaoRabbit.FALHAS,true));assertEquals(1,db.getCollection("execucoes").countDocuments());
   UUID chave=UUID.randomUUID(),responsavel=UUID.randomUUID();var pecas=java.util.List.of(new org.bson.Document("pecaId",1L).append("quantidade",2));
   assertTrue(repo.concluir(op,chave,responsavel,"Reparo concluído",pecas));assertFalse(repo.concluir(op,chave,responsavel,"Reparo concluído",pecas));
   assertThrows(MongoExecucaoRepository.Conflito.class,()->repo.concluir(op,chave,responsavel,"Outro resultado",pecas));
   var pubConclusao=new PublicadorConclusaoRabbit(repo,f,5000);assertThrows(java.io.IOException.class,pubConclusao::publicarUm);assertNotNull(repo.conclusaoPendente());
   canal.queueDeclare("teste.conclusoes",true,false,false,null);canal.queueBind("teste.conclusoes",PublicadorConclusaoRabbit.EXCHANGE,PublicadorConclusaoRabbit.ROTA);
   assertTrue(pubConclusao.publicarUm());assertFalse(pubConclusao.publicarUm());var conclusao=canal.basicGet("teste.conclusoes",true);assertNotNull(conclusao);
   var dados=new com.fasterxml.jackson.databind.ObjectMapper().readTree(conclusao.getBody());assertEquals("ExecucaoConcluida",dados.path("type").asText());assertEquals(responsavel.toString(),dados.path("payload").path("responsavelId").asText());assertEquals(2,dados.path("payload").path("pecasUtilizadas").get(0).path("quantidade").asInt());
   UUID op2=UUID.randomUUID(),msg2=UUID.randomUUID(),outraReserva=UUID.randomUUID();repo.aceitar(op2,msg2,saga,os,4,2,reserva,"c");var aceite=repo.pendente();assertTrue(repo.marcarPublicado(op2.toString(),aceite.get("outbox",org.bson.Document.class).getString("id")));
   var distribuicao=java.util.List.of(new org.bson.Document("reservaId",reserva.toString()).append("pecas",pecas),new org.bson.Document("reservaId",outraReserva.toString()).append("pecas",java.util.List.of()));
   assertTrue(repo.concluirPorReserva(op2,UUID.randomUUID(),responsavel,"Reparo",distribuicao));assertThrows(java.io.IOException.class,pubConclusao::publicarUm);assertNotNull(repo.conclusaoPendente());
   canal.queueDeclare("teste.conclusoes.v2",true,false,false,null);canal.queueBind("teste.conclusoes.v2",PublicadorConclusaoRabbit.EXCHANGE,"execution.conclusao.v2");assertTrue(pubConclusao.publicarUm());
   var v2=new com.fasterxml.jackson.databind.ObjectMapper().readTree(canal.basicGet("teste.conclusoes.v2",true).getBody());assertEquals(2,v2.path("version").intValue());assertEquals(msg2.toString(),v2.path("causationId").asText());assertEquals(2,v2.path("payload").path("reservas").size());
  }
 }
 @Test void interrupcaoIdempotenteImpedeConclusaoEPublicaConfirmacao()throws Exception{
  var f=new ConnectionFactory();f.setHost(rabbit.getHost());f.setPort(rabbit.getMappedPort(5672));f.setUsername("testuser");f.setPassword("testpass");
  try(var mongoClient=MongoClients.create("mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true");var conn=f.newConnection();var canal=conn.createChannel()){
   var db=mongoClient.getDatabase("execution_interrupcao");var repo=new MongoExecucaoRepository(db);var cons=new ConsumidorInterrupcaoRabbit(f,repo,5000);var pub=new PublicadorInterrupcaoRabbit(repo,f,5000);ConsumidorInterrupcaoRabbit.declarar(canal);canal.exchangeDeclare(PublicadorInterrupcaoRabbit.EXCHANGE,"topic",true);canal.confirmSelect();
   UUID exec=UUID.randomUUID(),pedido=UUID.randomUUID(),aceite=UUID.randomUUID(),saga=UUID.randomUUID(),os=UUID.randomUUID();
   String comando="""
    {"messageId":"%s","type":"SolicitarInterrupcao","version":1,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"c","sagaId":"%s","osId":"%s","payload":{"executionOperationId":"%s"}}
    """.formatted(pedido,saga,os,exec);
   canal.basicPublish(ConsumidorInterrupcaoRabbit.EXCHANGE,ConsumidorInterrupcaoRabbit.ROTA,null,comando.getBytes(StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(5000);assertThrows(IllegalStateException.class,cons::consumirUm);
   assertTrue(repo.aceitar(exec,aceite,saga,os,3,1,null,"c"));assertThrows(IllegalStateException.class,cons::consumirUm);
   var aceiteDoc=repo.pendente();assertTrue(repo.marcarPublicado(exec.toString(),aceiteDoc.get("outbox",org.bson.Document.class).getString("id")));
   assertTrue(cons.consumirUm());canal.basicPublish(ConsumidorInterrupcaoRabbit.EXCHANGE,ConsumidorInterrupcaoRabbit.ROTA,null,comando.getBytes(StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(5000);assertTrue(cons.consumirUm());
   assertThrows(MongoExecucaoRepository.Conflito.class,()->repo.concluir(exec,UUID.randomUUID(),UUID.randomUUID(),"Finalizado",java.util.List.of()));
   assertThrows(java.io.IOException.class,pub::publicarUm);assertNotNull(repo.interrupcaoPendente());
   var fila=canal.queueDeclare().getQueue();canal.queueBind(fila,PublicadorInterrupcaoRabbit.EXCHANGE,PublicadorInterrupcaoRabbit.ROTA);assertTrue(pub.publicarUm());assertFalse(pub.publicarUm());
   var resposta=canal.basicGet(fila,true);assertNotNull(resposta);var json=new com.fasterxml.jackson.databind.ObjectMapper().readTree(resposta.getBody());assertEquals("ExecucaoInterrompida",json.path("type").asText());assertEquals(pedido.toString(),json.path("causationId").asText());assertEquals(exec.toString(),json.path("payload").path("executionOperationId").asText());
   canal.basicPublish(ConsumidorInterrupcaoRabbit.EXCHANGE,ConsumidorInterrupcaoRabbit.ROTA,null,comando.replace(pedido.toString(),UUID.randomUUID().toString()).getBytes(StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(5000);assertTrue(cons.consumirUm());assertNotNull(canal.basicGet(ConsumidorInterrupcaoRabbit.FALHAS,true));
   UUID exec2=UUID.randomUUID();assertTrue(repo.aceitar(exec2,UUID.randomUUID(),saga,os,4,1,null,"c"));var pendente=repo.pendente();assertTrue(repo.marcarPublicado(exec2.toString(),pendente.get("outbox",org.bson.Document.class).getString("id")));
   var inicio=new java.util.concurrent.CountDownLatch(1);var pool=java.util.concurrent.Executors.newFixedThreadPool(2);
   try{var parada=pool.submit(()->{inicio.await();return repo.interromper(exec2,UUID.randomUUID(),saga,os,"c");});var conclusao=pool.submit(()->{inicio.await();try{return repo.concluir(exec2,UUID.randomUUID(),UUID.randomUUID(),"Finalizado",java.util.List.of());}catch(MongoExecucaoRepository.Conflito ex){return false;}});inicio.countDown();assertTrue(parada.get());boolean concluida=conclusao.get();var resultado=db.getCollection("execucoes").find(new org.bson.Document("_id",exec2.toString())).first();assertEquals(concluida?"CONCLUIDA":"INTERROMPIDA",resultado.getString("status"));assertEquals(concluida?"InterrupcaoRecusada":null,resultado.get("interrupcaoOutbox",org.bson.Document.class).getString("tipo"));}finally{pool.shutdownNow();}
  }
 }
 @Test void execucaoConcluidaPublicaRecusaIdempotente()throws Exception{
  var f=new ConnectionFactory();f.setHost(rabbit.getHost());f.setPort(rabbit.getMappedPort(5672));f.setUsername("testuser");f.setPassword("testpass");
  try(var mongoClient=MongoClients.create("mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true");var conn=f.newConnection();var canal=conn.createChannel()){
   var db=mongoClient.getDatabase("execution_recusa");var repo=new MongoExecucaoRepository(db);var cons=new ConsumidorInterrupcaoRabbit(f,repo,5000);var pub=new PublicadorInterrupcaoRabbit(repo,f,5000);ConsumidorInterrupcaoRabbit.declarar(canal);canal.exchangeDeclare(PublicadorInterrupcaoRabbit.EXCHANGE,"topic",true);var fila=canal.queueDeclare().getQueue();canal.queueBind(fila,PublicadorInterrupcaoRabbit.EXCHANGE,PublicadorInterrupcaoRabbit.ROTA);canal.confirmSelect();
   UUID exec=UUID.randomUUID(),saga=UUID.randomUUID(),os=UUID.randomUUID(),pedido=UUID.randomUUID();repo.aceitar(exec,UUID.randomUUID(),saga,os,1,1,null,"c");var aceite=repo.pendente();repo.marcarPublicado(exec.toString(),aceite.get("outbox",org.bson.Document.class).getString("id"));repo.concluir(exec,UUID.randomUUID(),UUID.randomUUID(),"Finalizado",java.util.List.of());
   String comando="""
    {"messageId":"%s","type":"SolicitarInterrupcao","version":1,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"c","sagaId":"%s","osId":"%s","payload":{"executionOperationId":"%s"}}
    """.formatted(pedido,saga,os,exec);
   for(int i=0;i<2;i++){canal.basicPublish(ConsumidorInterrupcaoRabbit.EXCHANGE,ConsumidorInterrupcaoRabbit.ROTA,null,comando.getBytes(StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(5000);assertTrue(cons.consumirUm());}
   assertTrue(pub.publicarUm());assertFalse(pub.publicarUm());var resposta=new com.fasterxml.jackson.databind.ObjectMapper().readTree(canal.basicGet(fila,true).getBody());assertEquals("InterrupcaoRecusada",resposta.path("type").asText());assertEquals("EXECUCAO_CONCLUIDA",resposta.path("payload").path("motivo").asText());assertEquals(pedido.toString(),resposta.path("causationId").asText());assertEquals("CONCLUIDA",db.getCollection("execucoes").find(new org.bson.Document("_id",exec.toString())).first().getString("status"));
  }
 }
 @Test void mensageriaDePausaRetomadaECancelamento()throws Exception{
  var f=new ConnectionFactory();f.setHost(rabbit.getHost());f.setPort(rabbit.getMappedPort(5672));f.setUsername("testuser");f.setPassword("testpass");
  try(var client=MongoClients.create("mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true");var conn=f.newConnection();var canal=conn.createChannel()){
   var db=client.getDatabase("execution_pausa_rabbit");var exec=new MongoExecucaoRepository(db);var repo=new MongoPausaExecucaoRepository(db);var cons=new ConsumidorPausaRabbit(f,repo,5000);var pub=new PublicadorPausaRabbit(repo,f,5000);
   ConsumidorPausaRabbit.declarar(canal);canal.exchangeDeclare(PublicadorPausaRabbit.EXCHANGE,"topic",true);var fila=canal.queueDeclare().getQueue();canal.queueBind(fila,PublicadorPausaRabbit.EXCHANGE,PublicadorPausaRabbit.ROTA);canal.confirmSelect();
   UUID id=UUID.randomUUID(),saga=UUID.randomUUID(),os=UUID.randomUUID(),pausa=UUID.randomUUID(),retomada=UUID.randomUUID();exec.aceitar(id,UUID.randomUUID(),saga,os,1,1,null,"c");exec.marcarPublicado(id.toString(),exec.pendente().get("outbox",org.bson.Document.class).getString("id"));
   String comando="""
   {"messageId":"%s","type":"SolicitarPausa","version":1,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"c","sagaId":"%s","osId":"%s","payload":{"executionOperationId":"%s"}}
   """.formatted(pausa,saga,os,id);
   for(int i=0;i<2;i++){canal.basicPublish(ConsumidorPausaRabbit.EXCHANGE,"execution.pausa.solicitar.v1",null,comando.getBytes(StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(5000);assertTrue(cons.consumirUm());}
   assertTrue(pub.publicarUm());var primeiro=new com.fasterxml.jackson.databind.ObjectMapper().readTree(canal.basicGet(fila,true).getBody());assertEquals("ExecucaoPausada",primeiro.path("type").asText());assertEquals(pausa.toString(),primeiro.path("causationId").asText());assertFalse(pub.publicarUm());
   assertTrue(exec.interromper(id,UUID.randomUUID(),saga,os,"c"));
   String retorno="""
   {"messageId":"%s","type":"SolicitarRetomada","version":1,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"c","sagaId":"%s","osId":"%s","payload":{"executionOperationId":"%s","pauseCommandId":"%s"}}
   """.formatted(retomada,saga,os,id,pausa);
   canal.basicPublish(ConsumidorPausaRabbit.EXCHANGE,"execution.pausa.retomar.v1",null,retorno.getBytes(StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(5000);assertTrue(cons.consumirUm());assertTrue(pub.publicarUm());var recusada=new com.fasterxml.jackson.databind.ObjectMapper().readTree(canal.basicGet(fila,true).getBody());assertEquals("RetomadaRecusada",recusada.path("type").asText());assertEquals("EXECUCAO_INTERROMPIDA",recusada.path("payload").path("motivo").asText());assertEquals("INTERROMPIDA",db.getCollection("execucoes").find(new org.bson.Document("_id",id.toString())).first().getString("status"));
  }
 }
 private static String evento(UUID op,UUID msg,UUID saga,UUID os,UUID reserva){return """
 {"messageId":"%s","type":"SolicitarExecucao","version":2,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"c","sagaId":"%s","osId":"%s","payload":{"operationId":"%s","orcamentoId":3,"orcamentoVersao":1,"reservaId":"%s"}}
 """.formatted(msg,saga,os,op,reserva);}
 private static void enviar(com.rabbitmq.client.Channel c,String corpo)throws Exception{c.basicPublish(ConsumidorExecucaoRabbit.EXCHANGE,ConsumidorExecucaoRabbit.ROTA,null,corpo.getBytes(StandardCharsets.UTF_8));c.waitForConfirmsOrDie(5000);}
}
class ExecutionProcessoCobertura {
 public static void main(String[] args){br.com.dgcar.execution.ExecutionApplication.main(args);System.exit(0);}
}
