package br.com.dgcar.execution.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ConsumidorDiagnosticoRabbit {
    public static final String EXCHANGE="dgcar.comandos.v1",ROTA="execution.diagnostico.solicitar.v2",FILA="execution.diagnostico.comandos.v2",FALHAS="execution.diagnostico.falhas.v2";
    private static final ObjectMapper JSON=new ObjectMapper();
    private final ConnectionFactory rabbit;private final MongoDiagnosticoRepository repo;private final long timeout;
    public ConsumidorDiagnosticoRabbit(ConnectionFactory rabbit,MongoDiagnosticoRepository repo,long timeout){this.rabbit=Objects.requireNonNull(rabbit);this.repo=Objects.requireNonNull(repo);if(timeout<=0)throw new IllegalArgumentException("Timeout inválido");this.timeout=timeout;}
    public static void declarar(Channel c)throws IOException{c.exchangeDeclare(EXCHANGE,"topic",true);c.queueDeclare(FILA,true,false,false,null);c.queueDeclare(FALHAS,true,false,false,null);c.queueBind(FILA,EXCHANGE,ROTA);}
    public boolean consumirUm()throws IOException,TimeoutException,InterruptedException{
        try(var c=rabbit.newConnection();var canal=c.createChannel()){
            var entrega=canal.basicGet(FILA,false);if(entrega==null)return false;
            try{processar(entrega.getBody());canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
            catch(IllegalArgumentException e){canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,ex,key,props,body)->devolvida.set(true));
                canal.basicPublish("",FALHAS,true,new AMQP.BasicProperties.Builder().contentType("application/json").deliveryMode(2).build(),entrega.getBody());
                canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Fila de falhas indisponível");canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
            return true;
        }
    }
    private void processar(byte[] corpo){
        if(corpo.length>65536)throw new IllegalArgumentException("Mensagem excede limite");
        try{JsonNode n=JSON.readTree(corpo);if(n==null||!"SolicitarDiagnostico".equals(texto(n,"type"))||!n.path("version").isIntegralNumber()||n.path("version").intValue()!=2)throw new IllegalArgumentException("Tipo ou versão inválidos");
            UUID mensagem=UUID.fromString(texto(n,"messageId")),saga=UUID.fromString(texto(n,"sagaId")),os=UUID.fromString(texto(n,"osId"));
            Instant.parse(texto(n,"occurredAt"));var payload=n.path("payload");var permite=payload.path("permiteSemItens");if(!permite.isMissingNode()&&!permite.isBoolean())throw new IllegalArgumentException("Permissão inválida");repo.solicitar(UUID.fromString(texto(payload,"operationId")),mensagem,saga,os,texto(n,"correlationId"),permite.asBoolean(false));
        }catch(IllegalArgumentException e){throw e;}catch(IOException|java.time.DateTimeException e){throw new IllegalArgumentException("Comando inválido",e);}
    }
    private static String texto(JsonNode n,String campo){if(n==null||!n.path(campo).isTextual()||n.path(campo).textValue().isBlank())throw new IllegalArgumentException("Campo inválido: "+campo);return n.path(campo).textValue();}
}
