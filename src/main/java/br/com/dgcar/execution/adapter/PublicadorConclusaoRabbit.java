package br.com.dgcar.execution.adapter;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.*;
import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.bson.Document;
public final class PublicadorConclusaoRabbit {
 public static final String EXCHANGE="dgcar.eventos.v1",ROTA="execution.conclusao.v1";
 private static final ObjectMapper JSON=new ObjectMapper();private final MongoExecucaoRepository repo;private final ConnectionFactory rabbit;private final long timeout;
 public PublicadorConclusaoRabbit(MongoExecucaoRepository repo,ConnectionFactory rabbit,long timeout){this.repo=Objects.requireNonNull(repo);this.rabbit=Objects.requireNonNull(rabbit);if(timeout<=0)throw new IllegalArgumentException();this.timeout=timeout;}
 public boolean publicarUm()throws IOException,TimeoutException,InterruptedException{
  var d=repo.conclusaoPendente();if(d==null)return false;var evento=d.get("conclusaoOutbox",Document.class);String id=evento.getString("id");
  int versao=d.getInteger("conclusaoVersao",1);var n=JSON.createObjectNode().put("messageId",id).put("type","ExecucaoConcluida").put("version",versao).put("occurredAt",evento.getString("ocorridoEm")).put("correlationId",d.getString("correlationId")).put("causationId",d.getString("mensagemId")).put("sagaId",d.getString("sagaId")).put("osId",d.getString("osId"));
  var p=n.putObject("payload").put("operationId",d.getString("_id")).put("orcamentoId",d.getLong("orcamentoId")).put("orcamentoVersao",d.getInteger("orcamentoVersao")).put("responsavelId",d.getString("responsavelId"));
  if(d.getString("reservaId")!=null)p.put("reservaId",d.getString("reservaId"));
  if(versao==1){var itens=p.putArray("pecasUtilizadas");for(var i:d.getList("pecasUtilizadas",Document.class))itens.addObject().put("pecaId",i.getLong("pecaId")).put("quantidade",i.getInteger("quantidade"));}
  else if(versao==2){var reservas=p.putArray("reservas");for(var r:d.getList("reservasUtilizadas",Document.class)){var partes=reservas.addObject().put("reservaId",r.getString("reservaId")).putArray("pecas");for(var i:r.getList("pecas",Document.class))partes.addObject().put("pecaId",i.getLong("pecaId")).put("quantidade",i.getInteger("quantidade"));}}
  else throw new IllegalStateException("Versão de conclusão desconhecida");
  try(var c=rabbit.newConnection();var canal=c.createChannel()){
   canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,ex,key,props,body)->devolvida.set(true));var props=new AMQP.BasicProperties.Builder().contentType("application/json").deliveryMode(2).messageId(id).type("ExecucaoConcluida").build();
   canal.basicPublish(EXCHANGE,versao==1?ROTA:"execution.conclusao.v2",true,props,JSON.writeValueAsBytes(n));canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Evento sem rota");
  }catch(InterruptedException e){Thread.currentThread().interrupt();throw e;}
  repo.marcarConclusaoPublicada(d.getString("_id"),id);return true;
 }
}
