package br.com.dgcar.execution.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.*;
import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.bson.Document;

public final class PublicadorPausaRabbit {
 public static final String EXCHANGE="dgcar.eventos.v1",ROTA="execution.pausa.v1";
 private static final ObjectMapper JSON=new ObjectMapper();
 private final MongoPausaExecucaoRepository repo;private final ConnectionFactory rabbit;private final long timeout;
 public PublicadorPausaRabbit(MongoPausaExecucaoRepository repo,ConnectionFactory rabbit,long timeout){this.repo=Objects.requireNonNull(repo);this.rabbit=Objects.requireNonNull(rabbit);if(timeout<=0)throw new IllegalArgumentException();this.timeout=timeout;}
 public boolean publicarUm()throws IOException,TimeoutException,InterruptedException {
  var documento=repo.pendente();if(documento==null)return false;
  var comando=documento.getList("coordenacoes",Document.class).stream().filter(x->!x.get("evento",Document.class).getBoolean("publicado")).findFirst().orElseThrow();
  var evento=comando.get("evento",Document.class);String id=evento.getString("id"),tipo=evento.getString("tipo");
  var mensagem=JSON.createObjectNode().put("messageId",id).put("type",tipo).put("version",1).put("occurredAt",evento.getString("ocorridoEm")).put("correlationId",comando.getString("correlationId")).put("causationId",comando.getString("comandoId")).put("sagaId",documento.getString("sagaId")).put("osId",documento.getString("osId"));
  var payload=mensagem.putObject("payload").put("executionOperationId",documento.getString("_id"));if(comando.getString("pausaId")!=null)payload.put("pauseCommandId",comando.getString("pausaId"));if(evento.getString("motivo")!=null)payload.put("motivo",evento.getString("motivo"));
  try(var conexao=rabbit.newConnection();var canal=conexao.createChannel()) {canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,ex,key,props,body)->devolvida.set(true));var props=new AMQP.BasicProperties.Builder().contentType("application/json").deliveryMode(2).messageId(id).type(tipo).build();canal.basicPublish(EXCHANGE,ROTA,true,props,JSON.writeValueAsBytes(mensagem));canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Evento sem rota");}
  catch(InterruptedException ex){Thread.currentThread().interrupt();throw ex;}
  repo.marcarPublicado(documento.getString("_id"),comando.getString("comandoId"),id);return true;
 }
}
