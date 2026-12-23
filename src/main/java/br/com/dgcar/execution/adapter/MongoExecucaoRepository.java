package br.com.dgcar.execution.adapter;

import com.mongodb.MongoWriteException;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import org.bson.Document;
import static com.mongodb.client.model.Filters.*;
import static com.mongodb.client.model.Updates.*;

/** Aceite e intenção de publicação no mesmo documento MongoDB. */
public final class MongoExecucaoRepository {
 private final MongoCollection<Document> execucoes;
 public MongoExecucaoRepository(MongoDatabase db){execucoes=Objects.requireNonNull(db).getCollection("execucoes").withWriteConcern(WriteConcern.MAJORITY);}
 public boolean aceitar(UUID operacao,UUID mensagem,UUID saga,UUID os,long orcamento,int versao,UUID reserva,String correlacao){
  Objects.requireNonNull(operacao);Objects.requireNonNull(mensagem);Objects.requireNonNull(saga);Objects.requireNonNull(os);
  if(orcamento<=0||versao<=0||correlacao==null||correlacao.isBlank()||correlacao.length()>128)throw new IllegalArgumentException("Solicitação inválida");
  var doc=new Document("_id",operacao.toString()).append("mensagemId",mensagem.toString()).append("sagaId",saga.toString()).append("osId",os.toString())
   .append("orcamentoId",orcamento).append("orcamentoVersao",versao).append("reservaId",reserva==null?null:reserva.toString()).append("correlationId",correlacao)
   .append("status","ACEITA").append("outbox",new Document("id",UUID.randomUUID().toString()).append("ocorridoEm",Instant.now().toString()).append("publicado",false));
  try{execucoes.insertOne(doc);return true;}catch(MongoWriteException e){
   if(e.getError().getCode()!=11000)throw e;var anterior=execucoes.find(eq("_id",operacao.toString())).first();
   if(anterior==null||!mensagem.toString().equals(anterior.getString("mensagemId"))||!saga.toString().equals(anterior.getString("sagaId"))||!os.toString().equals(anterior.getString("osId"))||!Long.valueOf(orcamento).equals(anterior.getLong("orcamentoId"))||!Integer.valueOf(versao).equals(anterior.getInteger("orcamentoVersao"))||!Objects.equals(reserva==null?null:reserva.toString(),anterior.getString("reservaId"))||!correlacao.equals(anterior.getString("correlationId")))throw new IllegalArgumentException("Operação de execução conflitante");
   return false;
  }
 }
 public Document pendente(){return execucoes.find(eq("outbox.publicado",false)).first();}
 public boolean marcarPublicado(String operacao,String evento){return execucoes.updateOne(and(eq("_id",operacao),eq("outbox.id",evento),eq("outbox.publicado",false)),set("outbox.publicado",true)).getModifiedCount()==1;}
 /** Interrompe uma execução específica; conclusão e interrupção disputam o mesmo estado. */
 public boolean interromper(UUID execucao,UUID mensagem,UUID saga,UUID os,String correlacao){
  Objects.requireNonNull(execucao);Objects.requireNonNull(mensagem);Objects.requireNonNull(saga);Objects.requireNonNull(os);
  if(correlacao==null||correlacao.isBlank()||correlacao.length()>128)throw new IllegalArgumentException("Correlação inválida");
  var evento=new Document("id",UUID.randomUUID().toString()).append("ocorridoEm",Instant.now().toString()).append("publicado",false);
  var resultado=execucoes.updateOne(and(eq("_id",execucao.toString()),eq("sagaId",saga.toString()),eq("osId",os.toString()),in("status","ACEITA","PAUSADA"),eq("outbox.publicado",true)),
   combine(set("status","INTERROMPIDA"),unset("pausaAtivaId"),set("interrupcaoMensagemId",mensagem.toString()),set("interrupcaoCorrelationId",correlacao),set("interrupcaoOutbox",evento)));
  if(resultado.getModifiedCount()==1)return true;
  var atual=execucoes.find(eq("_id",execucao.toString())).first();
  if(atual==null)throw new IllegalStateException("Execução ainda não recebida; reenfileirar interrupção");
  if(!saga.toString().equals(atual.getString("sagaId"))||!os.toString().equals(atual.getString("osId")))throw new IllegalArgumentException("Execução pertence a outra OS ou Saga");
  if("ACEITA".equals(atual.getString("status")))throw new IllegalStateException("Aceite ainda não publicado; reenfileirar interrupção");
  if("INTERROMPIDA".equals(atual.getString("status"))&&mensagem.toString().equals(atual.getString("interrupcaoMensagemId"))&&correlacao.equals(atual.getString("interrupcaoCorrelationId")))return false;
  if("CONCLUIDA".equals(atual.getString("status"))){
   var recusa=new Document("id",UUID.randomUUID().toString()).append("ocorridoEm",Instant.now().toString()).append("publicado",false).append("tipo","InterrupcaoRecusada");
   var gravada=execucoes.updateOne(and(eq("_id",execucao.toString()),eq("sagaId",saga.toString()),eq("osId",os.toString()),eq("status","CONCLUIDA"),exists("interrupcaoOutbox",false)),
    combine(set("interrupcaoMensagemId",mensagem.toString()),set("interrupcaoCorrelationId",correlacao),set("interrupcaoOutbox",recusa)));
   if(gravada.getModifiedCount()==1)return true;
   atual=execucoes.find(eq("_id",execucao.toString())).first();
   if(atual!=null&&mensagem.toString().equals(atual.getString("interrupcaoMensagemId"))&&correlacao.equals(atual.getString("interrupcaoCorrelationId")))return false;
  }
  throw new IllegalArgumentException("Interrupção conflitante ou execução já concluída");
 }
 public Document interrupcaoPendente(){return execucoes.find(eq("interrupcaoOutbox.publicado",false)).first();}
 public boolean marcarInterrupcaoPublicada(String operacao,String evento){return execucoes.updateOne(and(eq("_id",operacao),eq("interrupcaoOutbox.id",evento),eq("interrupcaoOutbox.publicado",false)),set("interrupcaoOutbox.publicado",true)).getModifiedCount()==1;}
 public static final class NaoEncontrada extends IllegalArgumentException{}
 public static final class Conflito extends IllegalStateException{}
 public record Responsavel(String nome,UUID operador){}
 public record ResumoExecucao(UUID operacaoId,String status,String mecanicoNome){}
 public record PaginaExecucoes(java.util.List<ResumoExecucao> execucoes,boolean haMais){}
 public record ItemFila(UUID operacaoId,UUID osId,String status,String mecanicoNome,Instant aceitoEm){}
 public record PaginaFila(java.util.List<ItemFila> execucoes,boolean haMais){}
 /** Ordena pelo instante de aceite e usa UUID para desempatar no mesmo milissegundo. */
 public PaginaFila fila(UUID apos){
  var elegivel=and(in("status","ACEITA","PAUSADA"),eq("outbox.publicado",true),ne("instanteFila",null));
  org.bson.conversions.Bson filtro=elegivel;
  if(apos!=null){
   var cursor=execucoes.find(eq("_id",apos.toString())).first();if(cursor==null)throw new IllegalArgumentException("Cursor inexistente");
   var outbox=cursor.get("outbox",Document.class);if(outbox==null||outbox.getString("ocorridoEm")==null)throw new IllegalArgumentException("Cursor sem instante de aceite");
   java.util.Date instante;try{instante=java.util.Date.from(Instant.parse(outbox.getString("ocorridoEm")));}catch(java.time.DateTimeException ex){throw new IllegalArgumentException("Cursor inválido",ex);}
   filtro=and(elegivel,or(gt("instanteFila",instante),and(eq("instanteFila",instante),gt("_id",apos.toString()))));
  }
  var conversao=new Document("$convert",new Document("input","$outbox.ocorridoEm").append("to","date").append("onError",null).append("onNull",null));
  var etapas=java.util.List.of(new Document("$addFields",new Document("instanteFila",conversao)),com.mongodb.client.model.Aggregates.match(filtro),com.mongodb.client.model.Aggregates.sort(new Document("instanteFila",1).append("_id",1)),com.mongodb.client.model.Aggregates.limit(101));
  var itens=new java.util.ArrayList<ItemFila>();boolean mais=false;
  for(var doc:execucoes.aggregate(etapas)){
   if(itens.size()==100){mais=true;break;}
   itens.add(new ItemFila(UUID.fromString(doc.getString("_id")),UUID.fromString(doc.getString("osId")),doc.getString("status"),doc.getString("mecanicoNome"),doc.getDate("instanteFila").toInstant()));
  }
  return new PaginaFila(java.util.List.copyOf(itens),mais);
 }
 public PaginaExecucoes listarPorOs(UUID os,UUID apos){
  Objects.requireNonNull(os);var filtro=apos==null?eq("osId",os.toString()):and(eq("osId",os.toString()),gt("_id",apos.toString()));
  var itens=new java.util.ArrayList<ResumoExecucao>();boolean mais=false;
  for(var doc:execucoes.find(filtro).sort(new Document("_id",1)).limit(101)){
   if(itens.size()==100){mais=true;break;}itens.add(new ResumoExecucao(UUID.fromString(doc.getString("_id")),doc.getString("status"),doc.getString("mecanicoNome")));
  }
  return new PaginaExecucoes(java.util.List.copyOf(itens),mais);
 }
 /** Atribuição por execução com histórico e idempotência no mesmo documento. */
 public boolean atribuirResponsavel(UUID operacao,UUID chave,UUID operador,String nome){
  Objects.requireNonNull(operacao);Objects.requireNonNull(chave);Objects.requireNonNull(operador);
  if(nome==null||nome.isBlank()||!nome.equals(nome.trim())||nome.length()>100||nome.chars().anyMatch(Character::isISOControl))throw new IllegalArgumentException("Nome inválido");
  String id=operacao.toString(),chaveTexto=chave.toString(),operadorTexto=operador.toString();
  var registro=new Document("chave",chaveTexto).append("operadorId",operadorTexto).append("nome",nome).append("registradoEm",Instant.now().toString());
  var filtro=and(eq("_id",id),in("status","ACEITA","PAUSADA"),ne("atribuicoes.chave",chaveTexto),exists("atribuicoes.999",false));
  var atualizacao=combine(set("mecanicoNome",nome),set("mecanicoOperadorId",operadorTexto),push("atribuicoes",registro));
  if(execucoes.updateOne(filtro,atualizacao).getModifiedCount()==1)return true;
  var atual=execucoes.find(eq("_id",id)).first();if(atual==null)throw new NaoEncontrada();
  var historico=atual.getList("atribuicoes",Document.class,java.util.List.of());
  for(var anterior:historico)if(chaveTexto.equals(anterior.getString("chave"))){if(operadorTexto.equals(anterior.getString("operadorId"))&&nome.equals(anterior.getString("nome")))return false;throw new Conflito();}
  throw new Conflito();
 }
 public Responsavel consultarResponsavel(UUID operacao){
  Objects.requireNonNull(operacao);var doc=execucoes.find(eq("_id",operacao.toString())).first();if(doc==null)throw new NaoEncontrada();
  String nome=doc.getString("mecanicoNome"),id=doc.getString("mecanicoOperadorId");return new Responsavel(nome,id==null?null:UUID.fromString(id));
 }
 /** A execução mais recentemente aceita é a referência operacional da ordem. */
 public String consultarNomeMaisRecente(UUID os){
  Objects.requireNonNull(os);
  var conversao=new Document("$convert",new Document("input","$outbox.ocorridoEm").append("to","date").append("onError",null).append("onNull",null));
  var etapas=java.util.List.of(com.mongodb.client.model.Aggregates.match(eq("osId",os.toString())),new Document("$addFields",new Document("instanteAceite",conversao)),com.mongodb.client.model.Aggregates.match(ne("instanteAceite",null)),com.mongodb.client.model.Aggregates.sort(new Document("instanteAceite",-1).append("_id",-1)),com.mongodb.client.model.Aggregates.limit(1));
  var doc=execucoes.aggregate(etapas).first();return doc==null?null:doc.getString("mecanicoNome");
 }
 public boolean concluir(UUID operacao,UUID chave,UUID responsavel,String observacao,java.util.List<Document> pecas){
  Objects.requireNonNull(operacao);Objects.requireNonNull(chave);Objects.requireNonNull(responsavel);Objects.requireNonNull(pecas);
  if(observacao==null||observacao.isBlank()||observacao.length()>2000||pecas.size()>500)throw new IllegalArgumentException("Conclusão inválida");
  var ids=new java.util.HashSet<Long>();var itens=new java.util.ArrayList<Document>();
  for(var p:pecas){long id=((Number)p.get("pecaId")).longValue();int quantidade=((Number)p.get("quantidade")).intValue();if(id<=0||quantidade<=0||!ids.add(id))throw new IllegalArgumentException("Peça inválida");itens.add(new Document("pecaId",id).append("quantidade",quantidade));}
  itens.sort(java.util.Comparator.comparingLong(p->p.getLong("pecaId")));
  String id=operacao.toString();var atual=execucoes.find(eq("_id",id)).first();if(atual==null)throw new NaoEncontrada();
  if(!itens.isEmpty()&&atual.getString("reservaId")==null)throw new IllegalArgumentException("Execução sem reserva");
  var evento=new Document("id",UUID.randomUUID().toString()).append("ocorridoEm",Instant.now().toString()).append("publicado",false);
  var result=execucoes.updateOne(and(eq("_id",id),eq("status","ACEITA"),eq("outbox.publicado",true)),combine(set("status","CONCLUIDA"),set("conclusaoChave",chave.toString()),set("responsavelId",responsavel.toString()),set("observacaoConclusao",observacao),set("pecasUtilizadas",itens),set("conclusaoOutbox",evento)));
  if(result.getModifiedCount()==1)return true;
  atual=execucoes.find(eq("_id",id)).first();if(atual==null)throw new NaoEncontrada();
  if("CONCLUIDA".equals(atual.getString("status"))&&chave.toString().equals(atual.getString("conclusaoChave"))&&responsavel.toString().equals(atual.getString("responsavelId"))&&observacao.equals(atual.getString("observacaoConclusao"))&&itens.equals(atual.getList("pecasUtilizadas",Document.class)))return false;
  throw new Conflito();
 }
 public Document conclusaoPendente(){return execucoes.find(eq("conclusaoOutbox.publicado",false)).first();}
 public boolean concluirPorReserva(UUID operacao,UUID chave,UUID responsavel,String observacao,java.util.List<Document> reservas){
  Objects.requireNonNull(operacao);Objects.requireNonNull(chave);Objects.requireNonNull(responsavel);Objects.requireNonNull(reservas);
  if(observacao==null||observacao.isBlank()||observacao.length()>2000||reservas.size()>500)throw new IllegalArgumentException("Conclusão inválida");
  var ids=new java.util.HashSet<String>();var normalizadas=new java.util.ArrayList<Document>();int total=0;
  for(var reserva:reservas){
   String reservaId=UUID.fromString(reserva.getString("reservaId")).toString();if(!ids.add(reservaId))throw new IllegalArgumentException("Reserva duplicada");
   var pecas=reserva.getList("pecas",Document.class);if(pecas==null||(total+=pecas.size())>500)throw new IllegalArgumentException("Peças inválidas");
   var idsPecas=new java.util.HashSet<Long>();var itens=new java.util.ArrayList<Document>();
   for(var p:pecas){long id=((Number)p.get("pecaId")).longValue();int qtd=((Number)p.get("quantidade")).intValue();if(id<=0||qtd<=0||!idsPecas.add(id))throw new IllegalArgumentException("Peça inválida");itens.add(new Document("pecaId",id).append("quantidade",qtd));}
   itens.sort(java.util.Comparator.comparingLong(p->p.getLong("pecaId")));normalizadas.add(new Document("reservaId",reservaId).append("pecas",itens));
  }
  normalizadas.sort(java.util.Comparator.comparing(d->d.getString("reservaId")));
  String id=operacao.toString();var atual=execucoes.find(eq("_id",id)).first();if(atual==null)throw new NaoEncontrada();
  if(atual.getString("reservaId")!=null&&!ids.contains(atual.getString("reservaId")))throw new IllegalArgumentException("Reserva da execução ausente");
  var evento=new Document("id",UUID.randomUUID().toString()).append("ocorridoEm",Instant.now().toString()).append("publicado",false);
  var resultado=execucoes.updateOne(and(eq("_id",id),eq("status","ACEITA"),eq("outbox.publicado",true)),combine(set("status","CONCLUIDA"),set("conclusaoChave",chave.toString()),set("responsavelId",responsavel.toString()),set("observacaoConclusao",observacao),set("reservasUtilizadas",normalizadas),set("conclusaoVersao",2),set("conclusaoOutbox",evento)));
  if(resultado.getModifiedCount()==1)return true;
  atual=execucoes.find(eq("_id",id)).first();if(atual==null)throw new NaoEncontrada();
  if("CONCLUIDA".equals(atual.getString("status"))&&Integer.valueOf(2).equals(atual.getInteger("conclusaoVersao"))&&chave.toString().equals(atual.getString("conclusaoChave"))&&responsavel.toString().equals(atual.getString("responsavelId"))&&observacao.equals(atual.getString("observacaoConclusao"))&&normalizadas.equals(atual.getList("reservasUtilizadas",Document.class)))return false;
  throw new Conflito();
 }
 public boolean marcarConclusaoPublicada(String operacao,String evento){return execucoes.updateOne(and(eq("_id",operacao),eq("conclusaoOutbox.id",evento),eq("conclusaoOutbox.publicado",false)),set("conclusaoOutbox.publicado",true)).getModifiedCount()==1;}
}
