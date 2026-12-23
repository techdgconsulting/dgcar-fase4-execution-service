package br.com.dgcar.execution.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ConsultaDiagnosticoHttpTest {
 @Test void consultaResultadoEListaComAutorizacao()throws Exception{
  UUID operacao=UUID.randomUUID(),diagnostico=UUID.randomUUID(),os=UUID.randomUUID();
  Document documento=new Document("_id",operacao.toString()).append("resultadoId",diagnostico.toString()).append("osId",os.toString()).append("sagaId",UUID.randomUUID().toString()).append("observacao","Trocar peça").append("itens",List.of(new Document("tipo","PECA").append("referenciaId",17L).append("quantidade",2)));
  var repo=new MongoDiagnosticoRepository(bancoSimulado(documento));var cred=new CredenciaisTeste();var http=HttpClient.newHttpClient();var json=new ObjectMapper();
  try(var api=ApiLocalExecution.iniciar(repo,0,cred.autorizador())){
   String base="http://127.0.0.1:"+api.porta(),detalhe=base+"/v1/diagnosticos/"+operacao+"/resultado",lista=base+"/v1/ordens/"+os+"/diagnosticos/concluidos";
   String atendente=cred.token("ATENDENTE",Instant.now()),mecanico=cred.token("MECANICO",Instant.now()),cliente=cred.token("CLIENTE",Instant.now());
   assertEquals(401,get(http,detalhe,null).statusCode());assertEquals(403,get(http,detalhe,cliente).statusCode());assertEquals(400,get(http,detalhe+"?x=1",atendente).statusCode());
   var resposta=get(http,detalhe,mecanico);assertEquals(200,resposta.statusCode());var dados=json.readTree(resposta.body());assertEquals(os.toString(),dados.path("osId").asText());assertEquals(diagnostico.toString(),dados.path("diagnosticoId").asText());assertEquals("Trocar peça",dados.path("observacao").asText());assertEquals(17,dados.path("itens").get(0).path("referenciaId").asLong());assertEquals(2,dados.path("itens").get(0).path("quantidade").asInt());
   assertEquals(403,get(http,lista,cliente).statusCode());assertEquals(400,get(http,lista+"?apos=invalido",atendente).statusCode());var pagina=json.readTree(get(http,lista,atendente).body());assertEquals(operacao.toString(),pagina.path("diagnosticos").get(0).path("operacaoId").asText());assertFalse(pagina.path("haMais").asBoolean());
  }
 }
 private static HttpResponse<String> get(HttpClient h,String url,String token)throws Exception{var b=HttpRequest.newBuilder(URI.create(url)).GET();if(token!=null)b.header("Authorization",token);return h.send(b.build(),HttpResponse.BodyHandlers.ofString());}
 @SuppressWarnings({"unchecked","rawtypes"})
 private static MongoDatabase bancoSimulado(Document documento){
  var docs=List.of(documento);
  var cursor=(MongoCursor<Document>)Proxy.newProxyInstance(ConsultaDiagnosticoHttpTest.class.getClassLoader(),new Class[]{MongoCursor.class},new java.lang.reflect.InvocationHandler(){int indice;public Object invoke(Object proxy,java.lang.reflect.Method metodo,Object[] args){return switch(metodo.getName()){case "hasNext"->indice<docs.size();case "next"->docs.get(indice++);case "close"->null;default->throw new UnsupportedOperationException(metodo.getName());};}});
  var encontrados=(FindIterable<Document>)Proxy.newProxyInstance(ConsultaDiagnosticoHttpTest.class.getClassLoader(),new Class[]{FindIterable.class},(proxy,metodo,args)->switch(metodo.getName()){case "projection","sort","limit"->proxy;case "first"->documento;case "iterator"->cursor;default->throw new UnsupportedOperationException(metodo.getName());});
  var colecao=(MongoCollection<Document>)Proxy.newProxyInstance(ConsultaDiagnosticoHttpTest.class.getClassLoader(),new Class[]{MongoCollection.class},(proxy,metodo,args)->switch(metodo.getName()){case "withWriteConcern"->proxy;case "find"->encontrados;default->throw new UnsupportedOperationException(metodo.getName());});
  return (MongoDatabase)Proxy.newProxyInstance(ConsultaDiagnosticoHttpTest.class.getClassLoader(),new Class[]{MongoDatabase.class},(proxy,metodo,args)->{if(metodo.getName().equals("getCollection"))return colecao;throw new UnsupportedOperationException(metodo.getName());});
 }
}
