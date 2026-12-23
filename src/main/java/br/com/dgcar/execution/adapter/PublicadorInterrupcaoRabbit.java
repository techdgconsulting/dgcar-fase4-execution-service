package br.com.dgcar.execution.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.*;
import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.bson.Document;

public final class PublicadorInterrupcaoRabbit {
 public static final String EXCHANGE="dgcar.eventos.v1",ROTA="execution.interrupcao.v1";
 private static final ObjectMapper JSON=new ObjectMapper();private final MongoExecucaoRepository repo;private final ConnectionFactory rabbit;private final long timeout;
 public PublicadorInterrupcaoRabbit(MongoExecucaoRepository repo,ConnectionFactory rabbit,long timeout){this.repo=Objects.requireNonNull(repo);this.rabbit=Objects.requireNonNull(rabbit);if(timeout<=0)throw new IllegalArgumentException();this.timeout=timeout;}
 public boolean publicarUm()throws IOException,TimeoutException,InterruptedException{
  var d=repo.interrupcaoPendente();if(d==null)return false;var evento=d.get("interrupcaoOutbox",Document.class);String id=evento.getString("id");
  String tipo=evento.getString("tipo")==null?"ExecucaoInterrompida":evento.getString("tipo");
  var n=JSON.createObjectNode().put("messageId",id).put("type",tipo).put("version",1).put("occurredAt",evento.getString("ocorridoEm")).put("correlationId",d.getString("interrupcaoCorrelationId")).put("causationId",d.getString("interrupcaoMensagemId")).put("sagaId",d.getString("sagaId")).put("osId",d.getString("osId"));var payload=n.putObject("payload").put("executionOperationId",d.getString("_id"));if("InterrupcaoRecusada".equals(tipo))payload.put("motivo","EXECUCAO_CONCLUIDA");
  try(var c=rabbit.newConnection();var canal=c.createChannel()){
   canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,ex,key,props,body)->devolvida.set(true));var props=new AMQP.BasicProperties.Builder().contentType("application/json").deliveryMode(2).messageId(id).type(tipo).build();
   canal.basicPublish(EXCHANGE,ROTA,true,props,JSON.writeValueAsBytes(n));canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Evento sem rota");
  }catch(InterruptedException e){Thread.currentThread().interrupt();throw e;}
  repo.marcarInterrupcaoPublicada(d.getString("_id"),id);return true;
 }
}
