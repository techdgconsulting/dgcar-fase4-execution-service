package br.com.dgcar.execution.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.*;
import java.io.IOException;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ConsumidorInterrupcaoRabbit {
 public static final String EXCHANGE="dgcar.comandos.v1",ROTA="execution.interrupcao.solicitar.v1",FILA="execution.interrupcao.comandos.v1",FALHAS="execution.interrupcao.falhas.v1";
 private static final ObjectMapper JSON=new ObjectMapper();private final ConnectionFactory rabbit;private final MongoExecucaoRepository repo;private final long timeout;
 public ConsumidorInterrupcaoRabbit(ConnectionFactory rabbit,MongoExecucaoRepository repo,long timeout){this.rabbit=Objects.requireNonNull(rabbit);this.repo=Objects.requireNonNull(repo);if(timeout<=0)throw new IllegalArgumentException();this.timeout=timeout;}
 public static void declarar(Channel c)throws IOException{c.exchangeDeclare(EXCHANGE,"topic",true);c.queueDeclare(FILA,true,false,false,null);c.queueDeclare(FALHAS,true,false,false,null);c.queueBind(FILA,EXCHANGE,ROTA);}
 public boolean consumirUm()throws IOException,TimeoutException,InterruptedException{
  try(var c=rabbit.newConnection();var canal=c.createChannel()){
   var entrega=canal.basicGet(FILA,false);if(entrega==null)return false;
   try{processar(entrega.getBody());canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
   catch(IllegalArgumentException ex){canal.confirmSelect();var retornada=new AtomicBoolean();canal.addReturnListener((code,text,exchange,key,props,body)->retornada.set(true));canal.basicPublish("",FALHAS,true,new AMQP.BasicProperties.Builder().deliveryMode(2).contentType("application/json").build(),entrega.getBody());canal.waitForConfirmsOrDie(timeout);if(retornada.get())throw new IOException("Fila de falhas indisponível");canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
   return true;
  }
 }
 private void processar(byte[] corpo){
  if(corpo.length>65536)throw new IllegalArgumentException("Comando excede limite");
  try{var n=JSON.readTree(corpo);if(n==null||!"SolicitarInterrupcao".equals(texto(n,"type"))||!n.path("version").isIntegralNumber()||n.path("version").intValue()!=1)throw new IllegalArgumentException("Comando inválido");
   UUID mensagem=UUID.fromString(texto(n,"messageId")),saga=UUID.fromString(texto(n,"sagaId")),os=UUID.fromString(texto(n,"osId"));Instant.parse(texto(n,"occurredAt"));String corr=texto(n,"correlationId");UUID execucao=UUID.fromString(texto(n.path("payload"),"executionOperationId"));repo.interromper(execucao,mensagem,saga,os,corr);
  }catch(IllegalArgumentException e){throw e;}catch(IOException|java.time.DateTimeException e){throw new IllegalArgumentException("Comando inválido",e);}
 }
 private static String texto(com.fasterxml.jackson.databind.JsonNode n,String campo){if(!n.path(campo).isTextual()||n.path(campo).asText().isBlank())throw new IllegalArgumentException("Campo inválido");return n.path(campo).asText();}
}
