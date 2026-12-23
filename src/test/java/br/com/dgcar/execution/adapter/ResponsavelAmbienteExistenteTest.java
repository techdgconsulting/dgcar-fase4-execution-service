package br.com.dgcar.execution.adapter;

import com.mongodb.client.MongoClients;
import java.net.URI;
import java.net.http.*;
import java.time.Instant;
import java.util.UUID;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named="dgcar.execution.ambiente",matches="true")
class ResponsavelAmbienteExistenteTest {
 @Test void atribuiConsultaRepeteEProtegeConcorrencia()throws Exception{
  String banco="teste_"+UUID.randomUUID().toString().replace("-","");
  try(var cliente=MongoClients.create(System.getenv("DGCAR_EXECUTION_MONGO_URI"))){var db=cliente.getDatabase(banco);try{
   var repo=new MongoExecucaoRepository(db);UUID id=UUID.randomUUID(),saga=UUID.randomUUID(),os=UUID.randomUUID();repo.aceitar(id,UUID.randomUUID(),saga,os,1,1,null,"corr");
   var cred=new CredenciaisTeste();String mecanico=cred.token("MECANICO",Instant.now()),atendente=cred.token("ATENDENTE",Instant.now()),clienteToken=cred.token("CLIENTE",Instant.now());var http=HttpClient.newHttpClient();
   String segredo="servico_"+"a".repeat(40);
   var diagnosticos=new MongoDiagnosticoRepository(db);
   try(var api=ApiLocalExecution.iniciar(diagnosticos,repo,0,cred.autorizador(),false,"127.0.0.1",segredo)){
    UUID osDiagnosticos=UUID.randomUUID();var pendentesMassa=new java.util.ArrayList<Document>();for(int i=1;i<=101;i++)pendentesMassa.add(new Document("_id",new UUID(2,i).toString()).append("osId",osDiagnosticos.toString()).append("sagaId",saga.toString()).append("status","PENDENTE"));db.getCollection("diagnosticos").insertMany(pendentesMassa);String pendentesUrl="http://127.0.0.1:"+api.porta()+"/v1/ordens/"+osDiagnosticos+"/diagnosticos";assertEquals(401,get(http,pendentesUrl,null).statusCode());assertEquals(403,get(http,pendentesUrl,clienteToken).statusCode());var jsonPendentes=new com.fasterxml.jackson.databind.ObjectMapper();var primeiraPagina=jsonPendentes.readTree(get(http,pendentesUrl,atendente).body());assertEquals(100,primeiraPagina.path("pendentes").size());assertTrue(primeiraPagina.path("haMais").asBoolean());String cursorPendentes=primeiraPagina.path("pendentes").get(99).path("operacaoId").asText();var paginaFinal=jsonPendentes.readTree(get(http,pendentesUrl+"?apos="+cursorPendentes,mecanico).body());assertEquals(1,paginaFinal.path("pendentes").size());assertEquals(new UUID(2,101).toString(),paginaFinal.path("pendentes").get(0).path("operacaoId").asText());assertFalse(paginaFinal.path("haMais").asBoolean());assertEquals(400,get(http,pendentesUrl+"?apos=invalido",atendente).statusCode());assertEquals(400,get(http,pendentesUrl+"?apos="+cursorPendentes+"&x=1",atendente).statusCode());
    UUID opDiagnostico=UUID.randomUUID(),resultadoDiagnostico=UUID.randomUUID();diagnosticos.solicitar(opDiagnostico,UUID.randomUUID(),saga,os,"corr");String detalhe="http://127.0.0.1:"+api.porta()+"/v1/diagnosticos/"+opDiagnostico+"/resultado",concluidos="http://127.0.0.1:"+api.porta()+"/v1/ordens/"+os+"/diagnosticos/concluidos";assertEquals(401,get(http,detalhe,null).statusCode());assertEquals(403,get(http,detalhe,clienteToken).statusCode());assertEquals(404,get(http,detalhe,atendente).statusCode());assertEquals(403,get(http,concluidos,clienteToken).statusCode());assertEquals(400,get(http,concluidos+"?apos=invalido",atendente).statusCode());
    diagnosticos.registrar(opDiagnostico,resultadoDiagnostico,"Revisão concluída",java.util.List.of(new br.com.dgcar.execution.domain.ItemDiagnostico(br.com.dgcar.execution.domain.ItemDiagnostico.Tipo.PECA,42,2)));var jsonDiagnostico=new com.fasterxml.jackson.databind.ObjectMapper();var detalheJson=jsonDiagnostico.readTree(get(http,detalhe,mecanico).body());assertEquals(resultadoDiagnostico.toString(),detalheJson.path("diagnosticoId").asText());assertEquals(os.toString(),detalheJson.path("osId").asText());assertEquals("Revisão concluída",detalheJson.path("observacao").asText());assertEquals(42,detalheJson.path("itens").get(0).path("referenciaId").asLong());assertEquals(2,detalheJson.path("itens").get(0).path("quantidade").asInt());var listaDiagnosticos=jsonDiagnostico.readTree(get(http,concluidos,atendente).body());assertEquals(1,listaDiagnosticos.path("diagnosticos").size());assertEquals(opDiagnostico.toString(),listaDiagnosticos.path("diagnosticos").get(0).path("operacaoId").asText());assertEquals(0,jsonDiagnostico.readTree(get(http,concluidos+"?apos="+opDiagnostico,atendente).body()).path("diagnosticos").size());assertEquals(200,get(http,detalhe,atendente).statusCode());assertEquals(400,get(http,detalhe+"?x=1",atendente).statusCode());
    String url="http://127.0.0.1:"+api.porta()+"/v1/execucoes/"+id+"/responsavel";UUID chave=UUID.randomUUID();
    assertEquals(401,get(http,url,null).statusCode());assertEquals(403,get(http,url,clienteToken).statusCode());assertEquals(403,put(http,url,atendente,chave,"Ana Costa").statusCode());
    assertTrue(new com.fasterxml.jackson.databind.ObjectMapper().readTree(get(http,url,atendente).body()).path("nome").isNull());
    assertEquals(201,put(http,url,mecanico,chave,"Ana Costa").statusCode());assertEquals(200,put(http,url,mecanico,chave,"Ana Costa").statusCode());
    assertEquals(409,put(http,url,mecanico,chave,"Outro Nome").statusCode());assertEquals(400,put(http,url,mecanico,UUID.randomUUID(),"  ").statusCode());
    assertEquals("Ana Costa",new com.fasterxml.jackson.databind.ObjectMapper().readTree(get(http,url,atendente).body()).path("nome").asText());
    String lista="http://127.0.0.1:"+api.porta()+"/v1/ordens/"+os+"/execucoes";
    assertEquals(401,get(http,lista,null).statusCode());assertEquals(403,get(http,lista,clienteToken).statusCode());
    var pagina=new com.fasterxml.jackson.databind.ObjectMapper().readTree(get(http,lista,atendente).body());assertEquals(1,pagina.path("execucoes").size());assertEquals(id.toString(),pagina.path("execucoes").get(0).path("operacaoId").asText());assertEquals("Ana Costa",pagina.path("execucoes").get(0).path("mecanicoNome").asText());assertFalse(pagina.path("haMais").asBoolean());
    assertEquals(0,new com.fasterxml.jackson.databind.ObjectMapper().readTree(get(http,lista+"?apos="+id,atendente).body()).path("execucoes").size());assertEquals(400,get(http,lista+"?apos=invalido",atendente).statusCode());assertEquals(400,get(http,lista+"?apos="+id+"&x=1",atendente).statusCode());
    assertEquals(0,new com.fasterxml.jackson.databind.ObjectMapper().readTree(get(http,lista.replace(os.toString(),UUID.randomUUID().toString()),atendente).body()).path("execucoes").size());
    UUID osPaginada=UUID.randomUUID();var massa=new java.util.ArrayList<Document>();for(int i=1;i<=101;i++)massa.add(new Document("_id",new UUID(0,i).toString()).append("osId",osPaginada.toString()).append("status","ACEITA"));db.getCollection("execucoes").insertMany(massa);
    String listaGrande=lista.replace(os.toString(),osPaginada.toString());var json=new com.fasterxml.jackson.databind.ObjectMapper();var primeira=json.readTree(get(http,listaGrande,atendente).body());assertEquals(100,primeira.path("execucoes").size());assertTrue(primeira.path("haMais").asBoolean());
    String cursor=primeira.path("execucoes").get(99).path("operacaoId").asText();var segunda=json.readTree(get(http,listaGrande+"?apos="+cursor,atendente).body());assertEquals(1,segunda.path("execucoes").size());assertFalse(segunda.path("haMais").asBoolean());
    var colecao=db.getCollection("execucoes");colecao.updateMany(new Document("osId",osPaginada.toString()),new Document("$set",new Document("outbox.publicado",true).append("outbox.ocorridoEm","2026-01-01T00:00:00.100Z")));
    colecao.updateOne(new Document("_id",new UUID(0,1).toString()),new Document("$set",new Document("status","PAUSADA")));
    colecao.updateOne(new Document("_id",new UUID(0,2).toString()),new Document("$set",new Document("status","CONCLUIDA")));
    colecao.updateOne(new Document("_id",new UUID(0,101).toString()),new Document("$set",new Document("outbox.ocorridoEm","2026-01-01T00:00:00Z")));
    colecao.insertOne(new Document("_id",new UUID(0,102).toString()).append("osId",osPaginada.toString()).append("status","ACEITA").append("outbox",new Document("publicado",true).append("ocorridoEm","2026-01-01T00:00:00.200Z")));
    String fila="http://127.0.0.1:"+api.porta()+"/v1/execucoes/fila";assertEquals(401,get(http,fila,null).statusCode());assertEquals(403,get(http,fila,clienteToken).statusCode());
    var primeiraFila=json.readTree(get(http,fila,mecanico).body());assertEquals(100,primeiraFila.path("execucoes").size());assertTrue(primeiraFila.path("haMais").asBoolean());assertEquals(new UUID(0,101).toString(),primeiraFila.path("execucoes").get(0).path("operacaoId").asText());assertEquals("PAUSADA",primeiraFila.path("execucoes").get(1).path("status").asText());assertEquals("2026-01-01T00:00:00Z",primeiraFila.path("execucoes").get(0).path("aceitoEm").asText());
    for(var item:primeiraFila.path("execucoes")){assertNotEquals("CONCLUIDA",item.path("status").asText());assertNotEquals(id.toString(),item.path("operacaoId").asText());}
    String fim=primeiraFila.path("execucoes").get(99).path("operacaoId").asText();var segundaFila=json.readTree(get(http,fila+"?apos="+fim,mecanico).body());assertEquals(1,segundaFila.path("execucoes").size());assertEquals(new UUID(0,102).toString(),segundaFila.path("execucoes").get(0).path("operacaoId").asText());assertFalse(segundaFila.path("haMais").asBoolean());assertEquals(400,get(http,fila+"?apos=invalido",mecanico).statusCode());assertEquals(400,get(http,fila+"?apos="+UUID.randomUUID(),mecanico).statusCode());
    String interno="http://127.0.0.1:"+api.porta()+"/interno/v1/ordens/"+os+"/responsavel";
    assertEquals(401,interna(http,interno,null).statusCode());assertEquals(401,interna(http,interno,"a".repeat(40)).statusCode());
    assertEquals("Ana Costa",new com.fasterxml.jackson.databind.ObjectMapper().readTree(interna(http,interno,segredo).body()).path("nome").asText());
    assertTrue(new com.fasterxml.jackson.databind.ObjectMapper().readTree(interna(http,interno.replace(os.toString(),UUID.randomUUID().toString()),segredo).body()).path("nome").isNull());
    UUID outraOs=UUID.randomUUID();
    colecao.insertOne(new org.bson.Document("_id",new UUID(1,2).toString()).append("osId",outraOs.toString()).append("mecanicoNome","Anterior").append("outbox",new org.bson.Document("ocorridoEm","2026-01-01T00:00:00Z")));
    colecao.insertOne(new org.bson.Document("_id",new UUID(1,1).toString()).append("osId",outraOs.toString()).append("mecanicoNome","Atual").append("outbox",new org.bson.Document("ocorridoEm","2026-01-01T00:00:00.100Z")));
    String outraUrl=interno.replace(os.toString(),outraOs.toString());assertEquals("Atual",json.readTree(interna(http,outraUrl,segredo).body()).path("nome").asText());
    colecao.insertOne(new org.bson.Document("_id",new UUID(1,3).toString()).append("osId",outraOs.toString()).append("outbox",new org.bson.Document("ocorridoEm","2026-01-01T00:00:00.100Z")));
    assertTrue(json.readTree(interna(http,outraUrl,segredo).body()).path("nome").isNull());
    UUID mesma=UUID.randomUUID();var inicio=new java.util.concurrent.CountDownLatch(1);var pool=java.util.concurrent.Executors.newFixedThreadPool(2);
    try{java.util.concurrent.Callable<Integer> chamada=()->{inicio.await();return put(http,url,mecanico,mesma,"Bruno Lima").statusCode();};var a=pool.submit(chamada);var b=pool.submit(chamada);inicio.countDown();assertEquals(java.util.Set.of(200,201),java.util.Set.of(a.get(),b.get()));}finally{pool.shutdownNow();}
    var doc=db.getCollection("execucoes").find(new Document("_id",id.toString())).first();assertNotNull(doc);assertEquals(2,doc.getList("atribuicoes",Document.class).size());
    repo.marcarPublicado(id.toString(),doc.get("outbox",Document.class).getString("id"));repo.concluir(id,UUID.randomUUID(),UUID.randomUUID(),"Concluída",java.util.List.of());
    assertEquals(409,put(http,url,mecanico,UUID.randomUUID(),"Terceiro Nome").statusCode());assertEquals(200,put(http,url,mecanico,mesma,"Bruno Lima").statusCode());
    assertEquals(404,get(http,url.replace(id.toString(),UUID.randomUUID().toString()),atendente).statusCode());
   }
  }finally{db.drop();}}
 }
 private static HttpResponse<String> get(HttpClient h,String url,String token)throws Exception{var q=HttpRequest.newBuilder(URI.create(url)).GET();if(token!=null)q.header("Authorization",token);return h.send(q.build(),HttpResponse.BodyHandlers.ofString());}
 private static HttpResponse<String> interna(HttpClient h,String url,String token)throws Exception{var q=HttpRequest.newBuilder(URI.create(url)).GET();if(token!=null)q.header("X-DGCar-Service-Token",token);return h.send(q.build(),HttpResponse.BodyHandlers.ofString());}
 private static HttpResponse<String> put(HttpClient h,String url,String token,UUID chave,String nome)throws Exception{String corpo=new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode().put("nome",nome).toString();return h.send(HttpRequest.newBuilder(URI.create(url)).header("Authorization",token).header("Idempotency-Key",chave.toString()).header("Content-Type","application/json").PUT(HttpRequest.BodyPublishers.ofString(corpo)).build(),HttpResponse.BodyHandlers.ofString());}
}
