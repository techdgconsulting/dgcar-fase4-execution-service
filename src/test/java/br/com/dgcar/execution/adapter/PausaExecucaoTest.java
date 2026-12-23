package br.com.dgcar.execution.adapter;

import com.mongodb.client.MongoClients;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class PausaExecucaoTest {
 @Container static final GenericContainer<?> mongo=new GenericContainer<>("mongo:7.0").withExposedPorts(27017);
 @Test void pausaRetomadaEOutboxSaoIdempotentes() {
  try(var client=MongoClients.create("mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true")) {
   var db=client.getDatabase("pausa_ciclos");var exec=new MongoExecucaoRepository(db);var pausas=new MongoPausaExecucaoRepository(db);
   UUID id=UUID.randomUUID(),saga=UUID.randomUUID(),os=UUID.randomUUID(),pausa=UUID.randomUUID(),retomada=UUID.randomUUID();
   exec.aceitar(id,UUID.randomUUID(),saga,os,1,1,null,"c");
   assertThrows(IllegalStateException.class,()->pausas.pausar(id,pausa,saga,os,"c"));
   exec.marcarPublicado(id.toString(),exec.pendente().get("outbox",Document.class).getString("id"));
   assertTrue(pausas.pausar(id,pausa,saga,os,"c"));assertFalse(pausas.pausar(id,pausa,saga,os,"c"));
   assertThrows(IllegalArgumentException.class,()->pausas.pausar(id,pausa,saga,os,"outra"));
   assertThrows(MongoExecucaoRepository.Conflito.class,()->exec.concluir(id,UUID.randomUUID(),UUID.randomUUID(),"fim",List.of()));
   assertThrows(IllegalArgumentException.class,()->pausas.retomar(id,retomada,saga,os,UUID.randomUUID(),"c"));
   assertTrue(pausas.retomar(id,retomada,saga,os,pausa,"c"));assertFalse(pausas.retomar(id,retomada,saga,os,pausa,"c"));
   UUID segunda=UUID.randomUUID();assertTrue(pausas.pausar(id,segunda,saga,os,"c"));
   for(int i=0;i<3;i++) {var doc=pausas.pendente();assertNotNull(doc);var registro=doc.getList("coordenacoes",Document.class).stream().filter(x->!x.get("evento",Document.class).getBoolean("publicado")).findFirst().orElseThrow();assertTrue(pausas.marcarPublicado(id.toString(),registro.getString("comandoId"),registro.get("evento",Document.class).getString("id")));}
   assertNull(pausas.pendente());
  }
 }
 @Test void conclusaoEConflitanteComPausaMesmoEmConcorrencia() throws Exception {
  try(var client=MongoClients.create("mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true")) {
   var db=client.getDatabase("pausa_corrida");var exec=new MongoExecucaoRepository(db);var pausas=new MongoPausaExecucaoRepository(db);
   UUID id=UUID.randomUUID(),saga=UUID.randomUUID(),os=UUID.randomUUID(),comando=UUID.randomUUID();exec.aceitar(id,UUID.randomUUID(),saga,os,1,1,null,"c");exec.marcarPublicado(id.toString(),exec.pendente().get("outbox",Document.class).getString("id"));
   var inicio=new CountDownLatch(1);var pool=Executors.newFixedThreadPool(2);
   try {var p=pool.submit(()->{inicio.await();return pausas.pausar(id,comando,saga,os,"c");});var c=pool.submit(()->{inicio.await();try{return exec.concluir(id,UUID.randomUUID(),UUID.randomUUID(),"fim",List.of());}catch(MongoExecucaoRepository.Conflito e){return false;}});inicio.countDown();assertTrue(p.get());boolean concluida=c.get();var doc=pausas.pendente();assertEquals(concluida?"CONCLUIDA":"PAUSADA",doc.getString("status"));var evento=doc.getList("coordenacoes",Document.class).get(0).get("evento",Document.class);assertEquals(concluida?"PausaRecusada":"ExecucaoPausada",evento.getString("tipo"));assertFalse(pausas.pausar(id,comando,saga,os,"c"));} finally {pool.shutdownNow();}
  }
 }
}
