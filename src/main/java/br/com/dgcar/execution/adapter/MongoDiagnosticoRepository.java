package br.com.dgcar.execution.adapter;

import br.com.dgcar.execution.domain.ItemDiagnostico;
import com.mongodb.MongoWriteException;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.bson.Document;
import static com.mongodb.client.model.Filters.*;
import static com.mongodb.client.model.Updates.*;

/** A intenção de evento é armazenada no mesmo documento que o diagnóstico. */
public final class MongoDiagnosticoRepository {
    public static final class NaoEncontrado extends IllegalArgumentException { public NaoEncontrado(){super("Solicitação não encontrada");} }
    public static final class ResultadoConflitante extends IllegalArgumentException { public ResultadoConflitante(){super("Diagnóstico já concluído com outro resultado");} }
    public record Pendente(UUID operacaoId,UUID sagaId){}
    public record Resultado(UUID operacaoId,UUID diagnosticoId,UUID osId,String observacao,List<ItemDiagnostico> itens){}
    public record ResumoResultado(UUID operacaoId,UUID diagnosticoId){}
    private final MongoCollection<Document> diagnosticos;
    public MongoDiagnosticoRepository(MongoDatabase banco) {
        diagnosticos=Objects.requireNonNull(banco).getCollection("diagnosticos").withWriteConcern(WriteConcern.MAJORITY);
    }
    public boolean solicitar(UUID operacao, UUID mensagem, UUID saga, UUID os, String correlacao) {
        return solicitar(operacao,mensagem,saga,os,correlacao,false);
    }
    public boolean solicitar(UUID operacao, UUID mensagem, UUID saga, UUID os, String correlacao,boolean permiteSemItens) {
        Objects.requireNonNull(operacao);Objects.requireNonNull(mensagem);Objects.requireNonNull(saga);Objects.requireNonNull(os);
        if(correlacao==null||correlacao.isBlank()||correlacao.length()>128)throw new IllegalArgumentException("Correlação inválida");
        Document doc=new Document("_id",operacao.toString()).append("mensagemId",mensagem.toString()).append("sagaId",saga.toString())
            .append("osId",os.toString()).append("correlationId",correlacao).append("permiteSemItens",permiteSemItens).append("status","PENDENTE");
        try {diagnosticos.insertOne(doc);return true;}
        catch(MongoWriteException e){
            if(e.getError().getCode()!=11000)throw e;
            Document anterior=diagnosticos.find(eq("_id",operacao.toString())).first();
            if(anterior==null||!saga.toString().equals(anterior.getString("sagaId"))||!os.toString().equals(anterior.getString("osId"))||!correlacao.equals(anterior.getString("correlationId"))||Boolean.TRUE.equals(anterior.getBoolean("permiteSemItens"))!=permiteSemItens)throw new IllegalArgumentException("Operação de diagnóstico conflitante");
            return false;
        }
    }
    public boolean registrar(UUID operacao, UUID resultadoId, String observacao, List<ItemDiagnostico> itens) {
        Objects.requireNonNull(operacao);Objects.requireNonNull(resultadoId);Objects.requireNonNull(itens);
        if(observacao==null||observacao.isBlank()||itens.size()>1000)throw new IllegalArgumentException("Diagnóstico inválido");
        if(itens.isEmpty()){var solicitacao=diagnosticos.find(eq("_id",operacao.toString())).first();if(solicitacao==null)throw new NaoEncontrado();if(!Boolean.TRUE.equals(solicitacao.getBoolean("permiteSemItens")))throw new IllegalArgumentException("Itens obrigatórios para esta solicitação");}
        var unicos=new HashSet<String>();
        var normalizados=itens.stream().sorted(Comparator.comparing(ItemDiagnostico::tipo).thenComparingLong(ItemDiagnostico::referenciaId)).map(i->{
            Objects.requireNonNull(i);if(!unicos.add(i.tipo()+":"+i.referenciaId()))throw new IllegalArgumentException("Item duplicado");
            return new Document("tipo",i.tipo().name()).append("referenciaId",i.referenciaId()).append("quantidade",i.quantidade());
        }).toList();
        String id=operacao.toString();
        Document evento=new Document("id",UUID.randomUUID().toString()).append("tipo","DiagnosticoRegistrado").append("ocorridoEm",java.time.Instant.now().toString()).append("publicado",false);
        var resposta=diagnosticos.updateOne(and(eq("_id",id),eq("status","PENDENTE")),combine(set("status","CONCLUIDO"),set("resultadoId",resultadoId.toString()),set("observacao",observacao),set("itens",normalizados),set("outbox",evento)));
        if(resposta.getModifiedCount()==1)return true;
        var anterior=diagnosticos.find(eq("_id",id)).first();
        if(anterior==null)throw new NaoEncontrado();
        if(!resultadoId.toString().equals(anterior.getString("resultadoId"))||!observacao.equals(anterior.getString("observacao"))||!normalizados.equals(anterior.getList("itens",Document.class)))throw new ResultadoConflitante();
        return false;
    }
    public List<Pendente> pendentesPorOs(UUID os) {
        return pendentesPorOs(os,null);
    }
    public List<Pendente> pendentesPorOs(UUID os,UUID apos) {
        Objects.requireNonNull(os);var resultado=new java.util.ArrayList<Pendente>();var filtro=and(eq("osId",os.toString()),eq("status","PENDENTE"));if(apos!=null)filtro=and(filtro,gt("_id",apos.toString()));
        for(var d:diagnosticos.find(filtro).sort(com.mongodb.client.model.Sorts.ascending("_id")).limit(101))
            resultado.add(new Pendente(UUID.fromString(d.getString("_id")),UUID.fromString(d.getString("sagaId"))));
        return List.copyOf(resultado);
    }
    public Resultado consultarResultado(UUID operacao){
        Objects.requireNonNull(operacao);var d=diagnosticos.find(and(eq("_id",operacao.toString()),eq("status","CONCLUIDO"))).projection(com.mongodb.client.model.Projections.include("_id","resultadoId","osId","observacao","itens")).first();if(d==null)return null;
        var itens=d.getList("itens",Document.class).stream().map(i->new ItemDiagnostico(ItemDiagnostico.Tipo.valueOf(i.getString("tipo")),((Number)i.get("referenciaId")).longValue(),((Number)i.get("quantidade")).intValue())).toList();
        return new Resultado(operacao,UUID.fromString(d.getString("resultadoId")),UUID.fromString(d.getString("osId")),d.getString("observacao"),List.copyOf(itens));
    }
    public List<ResumoResultado> concluidosPorOs(UUID os,UUID apos){
        Objects.requireNonNull(os);var filtro=and(eq("osId",os.toString()),eq("status","CONCLUIDO"));if(apos!=null)filtro=and(filtro,gt("_id",apos.toString()));var resultado=new java.util.ArrayList<ResumoResultado>();
        for(var d:diagnosticos.find(filtro).projection(com.mongodb.client.model.Projections.include("_id","resultadoId")).sort(com.mongodb.client.model.Sorts.ascending("_id")).limit(101))resultado.add(new ResumoResultado(UUID.fromString(d.getString("_id")),UUID.fromString(d.getString("resultadoId"))));return List.copyOf(resultado);
    }
    public Document pendente() { return diagnosticos.find(eq("outbox.publicado",false)).first(); }
    public boolean marcarPublicado(String operacao,String evento) {
        return diagnosticos.updateOne(and(eq("_id",operacao),eq("outbox.id",evento),eq("outbox.publicado",false)),set("outbox.publicado",true)).getModifiedCount()==1;
    }
}
