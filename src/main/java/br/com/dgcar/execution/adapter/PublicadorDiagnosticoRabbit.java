package br.com.dgcar.execution.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.bson.Document;

public final class PublicadorDiagnosticoRabbit {
    public static final String EXCHANGE="dgcar.eventos.v1", ROTA="execution.diagnostico.v2";
    private static final ObjectMapper JSON=new ObjectMapper();
    private final MongoDiagnosticoRepository repo;private final ConnectionFactory rabbit;private final long timeout;
    public PublicadorDiagnosticoRabbit(MongoDiagnosticoRepository repo,ConnectionFactory rabbit,long timeout){this.repo=Objects.requireNonNull(repo);this.rabbit=Objects.requireNonNull(rabbit);if(timeout<=0)throw new IllegalArgumentException("Timeout inválido");this.timeout=timeout;}
    public boolean publicarUm()throws IOException,TimeoutException,InterruptedException{
        Document doc=repo.pendente();if(doc==null)return false;Document evento=doc.get("outbox",Document.class);
        String id=evento.getString("id"), tipo=evento.getString("tipo");
        var corpo=JSON.createObjectNode().put("messageId",id).put("type",tipo).put("version",2).put("occurredAt",evento.getString("ocorridoEm"))
            .put("correlationId",doc.getString("correlationId")).put("causationId",doc.getString("mensagemId"))
            .put("sagaId",doc.getString("sagaId")).put("osId",doc.getString("osId"));
        var payload=corpo.putObject("payload").put("operationId",doc.getString("_id")).put("diagnosticoId",doc.getString("resultadoId"));
        var itens=payload.putArray("itens");for(Document item:doc.getList("itens",Document.class))itens.addObject().put("tipo",item.getString("tipo")).put("referenciaId",item.getLong("referenciaId")).put("quantidade",item.getInteger("quantidade"));
        try(var c=rabbit.newConnection();var canal=c.createChannel()){
            canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,ex,key,props,body)->devolvida.set(true));
            var props=new AMQP.BasicProperties.Builder().contentType("application/json").deliveryMode(2).messageId(id).type(tipo).build();
            canal.basicPublish(EXCHANGE,ROTA,true,props,JSON.writeValueAsBytes(corpo));canal.waitForConfirmsOrDie(timeout);
            if(devolvida.get())throw new IOException("Evento sem rota para consumidor");
        }catch(InterruptedException e){Thread.currentThread().interrupt();throw e;}
        repo.marcarPublicado(doc.getString("_id"),id);return true;
    }
}
