package br.com.dgcar.execution.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.*;
import java.io.IOException;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ConsumidorPausaRabbit {
 public static final String EXCHANGE="dgcar.comandos.v1", ROTA="execution.pausa.*.v1", FILA="execution.pausa.comandos.v1", FALHAS="execution.pausa.falhas.v1";
 private static final ObjectMapper JSON=new ObjectMapper();
 private final ConnectionFactory rabbit; private final MongoPausaExecucaoRepository repo; private final long timeout;
 public ConsumidorPausaRabbit(ConnectionFactory rabbit,MongoPausaExecucaoRepository repo,long timeout) {this.rabbit=Objects.requireNonNull(rabbit);this.repo=Objects.requireNonNull(repo);if(timeout<=0)throw new IllegalArgumentException();this.timeout=timeout;}
 public static void declarar(Channel canal)throws IOException {canal.exchangeDeclare(EXCHANGE,"topic",true);canal.queueDeclare(FILA,true,false,false,null);canal.queueDeclare(FALHAS,true,false,false,null);canal.queueBind(FILA,EXCHANGE,ROTA);}
 public boolean consumirUm()throws IOException,TimeoutException,InterruptedException {
  try(var conexao=rabbit.newConnection();var canal=conexao.createChannel()) {
   var entrega=canal.basicGet(FILA,false);if(entrega==null)return false;
   try {processar(entrega.getBody());canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
   catch(IllegalArgumentException ex) {canal.confirmSelect();var retornada=new AtomicBoolean();canal.addReturnListener((code,text,exchange,key,props,body)->retornada.set(true));canal.basicPublish("",FALHAS,true,new AMQP.BasicProperties.Builder().deliveryMode(2).contentType("application/json").build(),entrega.getBody());canal.waitForConfirmsOrDie(timeout);if(retornada.get())throw new IOException("Fila de falhas indisponível");canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
   return true;
  }
 }
 private void processar(byte[] corpo) {
  if(corpo.length>65536)throw new IllegalArgumentException("Comando excede limite");
  try {var n=JSON.readTree(corpo);if(n==null||!n.path("version").isIntegralNumber()||n.path("version").intValue()!=1)throw new IllegalArgumentException("Comando inválido");
   String tipo=texto(n,"type"),correlacao=texto(n,"correlationId");Instant.parse(texto(n,"occurredAt"));UUID comando=UUID.fromString(texto(n,"messageId")),saga=UUID.fromString(texto(n,"sagaId")),os=UUID.fromString(texto(n,"osId")),execucao=UUID.fromString(texto(n.path("payload"),"executionOperationId"));
   if("SolicitarPausa".equals(tipo))repo.pausar(execucao,comando,saga,os,correlacao);
   else if("SolicitarRetomada".equals(tipo))repo.retomar(execucao,comando,saga,os,UUID.fromString(texto(n.path("payload"),"pauseCommandId")),correlacao);
   else throw new IllegalArgumentException("Tipo de comando inválido");
  }catch(IllegalArgumentException ex){throw ex;}catch(IOException|java.time.DateTimeException ex){throw new IllegalArgumentException("Comando inválido",ex);}
 }
 private static String texto(JsonNode n,String campo){if(!n.path(campo).isTextual()||n.path(campo).asText().isBlank())throw new IllegalArgumentException("Campo inválido: "+campo);return n.path(campo).asText();}
}
