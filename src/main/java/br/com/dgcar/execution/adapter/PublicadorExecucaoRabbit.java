package br.com.dgcar.execution.adapter;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.*;
import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.bson.Document;

public final class PublicadorExecucaoRabbit {
 public static final String EXCHANGE="dgcar.eventos.v1",ROTA="execution.execucao.v2";
 private static final ObjectMapper JSON=new ObjectMapper();private final MongoExecucaoRepository repo;private final ConnectionFactory rabbit;private final long timeout;
 public PublicadorExecucaoRabbit(MongoExecucaoRepository repo,ConnectionFactory rabbit,long timeout){this.repo=Objects.requireNonNull(repo);this.rabbit=Objects.requireNonNull(rabbit);if(timeout<=0)throw new IllegalArgumentException();this.timeout=timeout;}
 public boolean publicarUm()throws IOException,TimeoutException,InterruptedException{
  Document d=repo.pendente();if(d==null)return false;var evento=d.get("outbox",Document.class);String id=evento.getString("id");
  var n=JSON.createObjectNode().put("messageId",id).put("type","ExecucaoAceita").put("version",2).put("occurredAt",evento.getString("ocorridoEm")).put("correlationId",d.getString("correlationId")).put("causationId",d.getString("mensagemId")).put("sagaId",d.getString("sagaId")).put("osId",d.getString("osId"));
  var p=n.putObject("payload").put("operationId",d.getString("_id")).put("orcamentoId",d.getLong("orcamentoId")).put("orcamentoVersao",d.getInteger("orcamentoVersao"));if(d.getString("reservaId")!=null)p.put("reservaId",d.getString("reservaId"));
  try(var c=rabbit.newConnection();var canal=c.createChannel()){
   canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,ex,key,props,body)->devolvida.set(true));var props=new AMQP.BasicProperties.Builder().contentType("application/json").deliveryMode(2).messageId(id).type("ExecucaoAceita").build();
   canal.basicPublish(EXCHANGE,ROTA,true,props,JSON.writeValueAsBytes(n));canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Evento sem rota");
  }catch(InterruptedException e){Thread.currentThread().interrupt();throw e;}
  repo.marcarPublicado(d.getString("_id"),id);return true;
 }
}
