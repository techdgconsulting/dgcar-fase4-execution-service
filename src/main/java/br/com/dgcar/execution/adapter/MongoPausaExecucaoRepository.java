package br.com.dgcar.execution.adapter;

import com.mongodb.WriteConcern;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.bson.Document;
import static com.mongodb.client.model.Filters.*;
import static com.mongodb.client.model.Updates.*;

/** Transições reversíveis e seus eventos são gravados no documento da execução. */
public final class MongoPausaExecucaoRepository {
 private final MongoCollection<Document> execucoes;
 public MongoPausaExecucaoRepository(MongoDatabase db) {
  execucoes=Objects.requireNonNull(db).getCollection("execucoes").withWriteConcern(WriteConcern.MAJORITY);
 }

 public boolean pausar(UUID execucao, UUID comando, UUID saga, UUID os, String correlacao) {
  validar(execucao,comando,saga,os,correlacao);
  var atual=buscar(execucao,saga,os);
  if(duplicado(atual,comando,"PAUSA",correlacao,null)) return false;
  var registro=registro(comando,"PAUSA",correlacao,null,"ExecucaoPausada");
  var filtro=and(eq("_id",execucao.toString()),eq("sagaId",saga.toString()),eq("osId",os.toString()),eq("status","ACEITA"),eq("outbox.publicado",true),ne("coordenacoes.comandoId",comando.toString()));
  if(execucoes.updateOne(filtro,combine(set("status","PAUSADA"),set("pausaAtivaId",comando.toString()),push("coordenacoes",registro))).getModifiedCount()==1) return true;
  atual=buscar(execucao,saga,os);
  if(duplicado(atual,comando,"PAUSA",correlacao,null)) return false;
  if("CONCLUIDA".equals(atual.getString("status"))||"INTERROMPIDA".equals(atual.getString("status"))) {
   String estado=atual.getString("status");
   registro=registro(comando,"PAUSA",correlacao,null,"PausaRecusada");
   registro.get("evento",Document.class).append("motivo","EXECUCAO_"+estado);
   if(execucoes.updateOne(and(eq("_id",execucao.toString()),eq("sagaId",saga.toString()),eq("osId",os.toString()),eq("status",estado),ne("coordenacoes.comandoId",comando.toString())),push("coordenacoes",registro)).getModifiedCount()==1) return true;
   if(duplicado(buscar(execucao,saga,os),comando,"PAUSA",correlacao,null)) return false;
  }
  throw new IllegalStateException("Não foi possível pausar a execução; verificar estado ou reenfileirar");
 }

 public boolean retomar(UUID execucao, UUID comando, UUID saga, UUID os, UUID pausa, String correlacao) {
  validar(execucao,comando,saga,os,correlacao); Objects.requireNonNull(pausa);
  var atual=buscar(execucao,saga,os);
  if(duplicado(atual,comando,"RETOMADA",correlacao,pausa)) return false;
  var registro=registro(comando,"RETOMADA",correlacao,pausa,"ExecucaoRetomada");
  if(execucoes.updateOne(and(eq("_id",execucao.toString()),eq("sagaId",saga.toString()),eq("osId",os.toString()),eq("status","PAUSADA"),eq("pausaAtivaId",pausa.toString()),ne("coordenacoes.comandoId",comando.toString())),combine(set("status","ACEITA"),unset("pausaAtivaId"),push("coordenacoes",registro))).getModifiedCount()==1) return true;
  atual=buscar(execucao,saga,os);
  if(duplicado(atual,comando,"RETOMADA",correlacao,pausa)) return false;
  if("INTERROMPIDA".equals(atual.getString("status"))||"CONCLUIDA".equals(atual.getString("status"))) {
   String estado=atual.getString("status");registro=registro(comando,"RETOMADA",correlacao,pausa,"RetomadaRecusada");
   registro.get("evento",Document.class).append("motivo","EXECUCAO_"+estado);
   if(execucoes.updateOne(and(eq("_id",execucao.toString()),eq("sagaId",saga.toString()),eq("osId",os.toString()),eq("status",estado),ne("coordenacoes.comandoId",comando.toString())),push("coordenacoes",registro)).getModifiedCount()==1) return true;
   if(duplicado(buscar(execucao,saga,os),comando,"RETOMADA",correlacao,pausa)) return false;
  }
  if("PAUSADA".equals(atual.getString("status")))throw new IllegalArgumentException("Pausa ativa não corresponde ao comando de retomada");
  throw new IllegalStateException("Pausa ativa não corresponde ao comando de retomada");
 }

 public Document pendente() { return execucoes.find(elemMatch("coordenacoes",eq("evento.publicado",false))).first(); }
 public boolean marcarPublicado(String execucao,String comando,String evento) {
  return execucoes.updateOne(and(eq("_id",execucao),elemMatch("coordenacoes",and(eq("comandoId",comando),eq("evento.id",evento),eq("evento.publicado",false)))),set("coordenacoes.$.evento.publicado",true)).getModifiedCount()==1;
 }
 private static Document registro(UUID comando,String tipo,String correlacao,UUID pausa,String evento) {
  return new Document("comandoId",comando.toString()).append("tipo",tipo).append("correlationId",correlacao).append("pausaId",pausa==null?null:pausa.toString()).append("evento",new Document("id",UUID.randomUUID().toString()).append("tipo",evento).append("ocorridoEm",Instant.now().toString()).append("publicado",false));
 }
 private Document buscar(UUID execucao,UUID saga,UUID os) {
  var atual=execucoes.find(eq("_id",execucao.toString())).first();
  if(atual==null) throw new IllegalStateException("Execução ainda não recebida");
  if(!saga.toString().equals(atual.getString("sagaId"))||!os.toString().equals(atual.getString("osId"))) throw new IllegalArgumentException("Execução pertence a outra OS ou Saga");
  return atual;
 }
 private static boolean duplicado(Document atual,UUID comando,String tipo,String correlacao,UUID pausa) {
  List<Document> registros=atual.getList("coordenacoes",Document.class);
  if(registros==null) return false;
  for(var registro:registros) if(comando.toString().equals(registro.getString("comandoId"))) {
   if(!tipo.equals(registro.getString("tipo"))||!correlacao.equals(registro.getString("correlationId"))||!Objects.equals(pausa==null?null:pausa.toString(),registro.getString("pausaId"))) throw new IllegalArgumentException("Comando de coordenação conflitante");
   return true;
  }
  return false;
 }
 private static void validar(UUID execucao,UUID comando,UUID saga,UUID os,String correlacao) {
  Objects.requireNonNull(execucao);Objects.requireNonNull(comando);Objects.requireNonNull(saga);Objects.requireNonNull(os);
  if(correlacao==null||correlacao.isBlank()||correlacao.length()>128) throw new IllegalArgumentException("Correlação inválida");
 }
}
