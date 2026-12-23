package br.com.dgcar.execution.adapter;

import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.MongoClients;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class ApiLocalExecutionTest {
    private static final CredenciaisTeste credenciais;
    private static final String token;
    static {try{credenciais=new CredenciaisTeste();token=credenciais.token("MECANICO",java.time.Instant.now());}catch(Exception e){throw new ExceptionInInitializerError(e);}}
    @Container static final GenericContainer<?> mongo=new GenericContainer<>("mongo:7.0").withExposedPorts(27017).waitingFor(Wait.forListeningPort());
    private String uri(){return "mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true";}
    @Test void permiteDiagnosticoSemNovosItensQuandoOsJaPossuiItens()throws Exception{
        try(var client=MongoClients.create(uri())){
            var repo=new MongoDiagnosticoRepository(client.getDatabase("api_sem_itens"));UUID permitido=UUID.randomUUID(),bloqueado=UUID.randomUUID(),saga=UUID.randomUUID(),os=UUID.randomUUID();
            repo.solicitar(permitido,UUID.randomUUID(),saga,os,"c",true);repo.solicitar(bloqueado,UUID.randomUUID(),saga,os,"c");
            try(var api=ApiLocalExecution.iniciar(repo,0,credenciais.autorizador())){
                var http=HttpClient.newHttpClient();String corpo="{\"observacao\":\"Diagnóstico sem novos itens\"}",explicito="{\"observacao\":\"Diagnóstico sem novos itens\",\"itens\":[]}",chave=UUID.randomUUID().toString();
                assertEquals(400,post(http,api,bloqueado,chave,corpo).statusCode());var criada=post(http,api,permitido,chave,corpo);assertEquals(201,criada.statusCode());assertEquals(200,post(http,api,permitido,chave,explicito).statusCode());assertTrue(repo.consultarResultado(permitido).itens().isEmpty());
            }
        }
    }
    @Test void consultaPendenciasERegistraComIdempotencia()throws Exception{
        try(var client=MongoClients.create(uri())){
            var banco=client.getDatabase("api_execution");var repo=new MongoDiagnosticoRepository(banco);
            UUID op=UUID.randomUUID(),saga=UUID.randomUUID(),os=UUID.randomUUID(),resultado=UUID.randomUUID();
            repo.solicitar(op,UUID.randomUUID(),saga,os,"c");
            assertThrows(IllegalArgumentException.class,()->ApiLocalExecution.iniciar(repo,null,0,credenciais.autorizador(),false,"localhost"));
            try(var api=ApiLocalExecution.iniciar(repo,null,0,credenciais.autorizador(),false,"0.0.0.0")){
                var http=HttpClient.newHttpClient();var pendentes=get(http,api,"/v1/ordens/"+os+"/diagnosticos");
                String caminho="/v1/ordens/"+os+"/diagnosticos";
                assertEquals(401,consultarCom(http,api,caminho,null));assertEquals(401,consultarCom(http,api,caminho,"Bearer invalido"));
                assertEquals(401,consultarCom(http,api,caminho,credenciais.token("MECANICO",java.time.Instant.now().minusSeconds(600))));
                assertEquals(401,consultarCom(http,api,caminho,new CredenciaisTeste().token("MECANICO",java.time.Instant.now())));
                assertEquals(403,consultarCom(http,api,caminho,credenciais.token("CLIENTE",java.time.Instant.now())));
                String atendente=credenciais.token("ATENDENTE",java.time.Instant.now());String gestor=credenciais.token("GESTOR",java.time.Instant.now());
                assertEquals(200,consultarCom(http,api,caminho,atendente));assertEquals(200,consultarCom(http,api,caminho,gestor));
                assertEquals(403,registrarCom(http,api,op,atendente));assertEquals(403,registrarCom(http,api,op,credenciais.token("CLIENTE",java.time.Instant.now())));
                assertEquals(401,registrarCom(http,api,op,null));
                // Uma tentativa proibida não conclui o diagnóstico.
                assertEquals(1,new ObjectMapper().readTree(get(http,api,caminho).body()).path("pendentes").size());
                UUID opGestor=UUID.randomUUID();repo.solicitar(opGestor,UUID.randomUUID(),saga,UUID.randomUUID(),"c");
                assertEquals(201,registrarCom(http,api,opGestor,gestor));
                assertEquals(200,pendentes.statusCode());var json=new ObjectMapper().readTree(pendentes.body());assertEquals(op.toString(),json.path("pendentes").get(0).path("operacaoId").asText());
                assertEquals(0,new ObjectMapper().readTree(get(http,api,"/v1/ordens/"+UUID.randomUUID()+"/diagnosticos").body()).path("pendentes").size());
                String body="{\"observacao\":\"Trocar filtro\",\"itens\":[{\"tipo\":\"PECA\",\"referenciaId\":1,\"quantidade\":2}]}";
                var primeira=post(http,api,op,resultado.toString(),body);assertEquals(201,primeira.statusCode());
                var repetida=post(http,api,op,resultado.toString(),body);assertEquals(200,repetida.statusCode());assertEquals(primeira.body(),repetida.body());
                assertEquals(409,post(http,api,op,resultado.toString(),body.replace("filtro","peça")).statusCode());
                assertEquals(409,post(http,api,op,UUID.randomUUID().toString(),body).statusCode());
                assertEquals(404,post(http,api,UUID.randomUUID(),resultado.toString(),body).statusCode());
                assertEquals(400,post(http,api,op,"invalid",body).statusCode());
                assertEquals(400,post(http,api,op,resultado.toString(),body.replace("\"quantidade\":2","\"quantidade\":0")).statusCode());
                assertEquals(0,new ObjectMapper().readTree(get(http,api,"/v1/ordens/"+os+"/diagnosticos").body()).path("pendentes").size());
                UUID outraOp=UUID.randomUUID();repo.solicitar(outraOp,UUID.randomUUID(),saga,os,"c");
                var outro=post(http,api,outraOp,resultado.toString(),body);assertEquals(201,outro.statusCode());
                assertNotEquals(new ObjectMapper().readTree(primeira.body()).path("diagnosticoId").asText(),new ObjectMapper().readTree(outro.body()).path("diagnosticoId").asText());
                var armazenado=banco.getCollection("diagnosticos").find(new org.bson.Document("_id",op.toString())).first();
                assertNotNull(armazenado);assertEquals("CONCLUIDO",armazenado.getString("status"));assertFalse(armazenado.get("outbox",org.bson.Document.class).getBoolean("publicado"));
            }
        }
    }
    @Test void pedidosConcorrentesDeMesmoResultadoSaoIdempotentes()throws Exception{
        try(var cliente=MongoClients.create(uri())){
            var repo=new MongoDiagnosticoRepository(cliente.getDatabase("api_execution_concorrencia"));var op=UUID.randomUUID();repo.solicitar(op,UUID.randomUUID(),UUID.randomUUID(),UUID.randomUUID(),"c");
            try(var api=ApiLocalExecution.iniciar(repo,0,credenciais.autorizador())){
                var http=HttpClient.newHttpClient();var inicio=new CountDownLatch(1);var pool=Executors.newFixedThreadPool(2);String chave=UUID.randomUUID().toString();
                String body="{\"observacao\":\"Diagnóstico\",\"itens\":[{\"tipo\":\"SERVICO\",\"referenciaId\":2,\"quantidade\":1}]}";
                try{
                    var a=pool.submit(()->{inicio.await();return post(http,api,op,chave,body);});var b=pool.submit(()->{inicio.await();return post(http,api,op,chave,body);});
                    inicio.countDown();var x=a.get();var y=b.get();assertEquals(java.util.Set.of(200,201),java.util.Set.of(x.statusCode(),y.statusCode()));assertEquals(x.body(),y.body());
                }finally{pool.shutdownNow();}
            }
        }
    }
    @Test void profissionalConcluiExecucaoUmaVez()throws Exception{
        try(var cliente=MongoClients.create(uri())){
            var db=cliente.getDatabase("api_conclusao");var diagnosticos=new MongoDiagnosticoRepository(db);var execucoes=new MongoExecucaoRepository(db);
            UUID op=UUID.randomUUID(),saga=UUID.randomUUID(),os=UUID.randomUUID();execucoes.aceitar(op,UUID.randomUUID(),saga,os,5,1,UUID.randomUUID(),"c");
            var pendente=execucoes.pendente();assertTrue(execucoes.marcarPublicado(op.toString(),pendente.get("outbox",org.bson.Document.class).getString("id")));
            try(var api=ApiLocalExecution.iniciar(diagnosticos,execucoes,0,credenciais.autorizador())){
                var http=HttpClient.newHttpClient();String chave=UUID.randomUUID().toString();String body="{\"observacao\":\"Reparo concluído\",\"pecasUtilizadas\":[{\"pecaId\":1,\"quantidade\":2}]}";
                assertEquals(403,concluir(http,api,op,chave,credenciais.token("ATENDENTE",java.time.Instant.now()),body));
                assertEquals(201,concluir(http,api,op,chave,token,body));assertEquals(200,concluir(http,api,op,chave,token,body));
                assertEquals(409,concluir(http,api,op,chave,token,body.replace("concluído","outro")));assertNotNull(execucoes.conclusaoPendente());
            }
        }
    }
    @Test void conclusaoV2IdentificaCadaReservaEReentregaEquivalente()throws Exception{
        try(var cliente=MongoClients.create(uri())){
            var db=cliente.getDatabase("api_conclusao_v2");var diagnosticos=new MongoDiagnosticoRepository(db);var execucoes=new MongoExecucaoRepository(db);
            UUID op=UUID.randomUUID(),reserva1=UUID.randomUUID(),reserva2=UUID.randomUUID();execucoes.aceitar(op,UUID.randomUUID(),UUID.randomUUID(),UUID.randomUUID(),5,1,reserva1,"c");
            var pendente=execucoes.pendente();assertTrue(execucoes.marcarPublicado(op.toString(),pendente.get("outbox",org.bson.Document.class).getString("id")));
            try(var api=ApiLocalExecution.iniciar(diagnosticos,execucoes,0,credenciais.autorizador())){assertEquals(503,concluirV2(HttpClient.newHttpClient(),api,op,UUID.randomUUID().toString(),token,"{}"));assertNull(execucoes.conclusaoPendente());}
            try(var api=ApiLocalExecution.iniciar(diagnosticos,execucoes,0,credenciais.autorizador(),true)){
                var http=HttpClient.newHttpClient();String chave=UUID.randomUUID().toString();
                String a="{\"reservaId\":\""+reserva1+"\",\"pecas\":[{\"pecaId\":1,\"quantidade\":2}]}";String b="{\"reservaId\":\""+reserva2+"\",\"pecas\":[{\"pecaId\":1,\"quantidade\":1}]}";
                String corpo="{\"observacao\":\"Reparo\",\"reservas\":["+a+","+b+"]}";
                assertEquals(403,concluirV2(http,api,op,chave,credenciais.token("ATENDENTE",java.time.Instant.now()),corpo));
                assertEquals(400,concluirV2(http,api,op,chave,token,"{\"observacao\":\"Reparo\",\"reservas\":["+b+"]}"));
                assertEquals(400,concluirV2(http,api,op,chave,token,"{\"observacao\":\"Reparo\",\"reservas\":["+a+","+a+"]}"));
                assertEquals(201,concluirV2(http,api,op,chave,token,corpo));
                assertEquals(200,concluirV2(http,api,op,chave,token,"{\"observacao\":\"Reparo\",\"reservas\":["+b+","+a+"]}"));
                assertEquals(409,concluirV2(http,api,op,chave,token,corpo.replace("\"quantidade\":2","\"quantidade\":3")));
                assertEquals(2,execucoes.conclusaoPendente().getInteger("conclusaoVersao"));
            }
        }
    }
    private static int concluirV2(HttpClient http,ApiLocalExecution api,UUID op,String chave,String auth,String body)throws Exception{
        var req=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+api.porta()+"/v2/execucoes/"+op+"/conclusao")).header("Authorization",auth).header("Content-Type","application/json").header("Idempotency-Key",chave).POST(HttpRequest.BodyPublishers.ofString(body)).build();return http.send(req,HttpResponse.BodyHandlers.discarding()).statusCode();
    }
    private static int concluir(HttpClient http,ApiLocalExecution api,UUID op,String chave,String auth,String body)throws Exception{
        var req=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+api.porta()+"/v1/execucoes/"+op+"/conclusao")).header("Authorization",auth).header("Content-Type","application/json").header("Idempotency-Key",chave).POST(HttpRequest.BodyPublishers.ofString(body)).build();return http.send(req,HttpResponse.BodyHandlers.discarding()).statusCode();
    }
    private static HttpResponse<String> get(HttpClient http,ApiLocalExecution api,String path)throws Exception{
        return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+api.porta()+path)).header("Authorization",token).GET().build(),HttpResponse.BodyHandlers.ofString());
    }
    private static HttpResponse<String> post(HttpClient http,ApiLocalExecution api,UUID op,String chave,String body)throws Exception{
        return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+api.porta()+"/v1/diagnosticos/"+op+"/resultado")).header("Authorization",token).header("Content-Type","application/json").header("Idempotency-Key",chave).POST(HttpRequest.BodyPublishers.ofString(body)).build(),HttpResponse.BodyHandlers.ofString());
    }
    private static int consultarCom(HttpClient http,ApiLocalExecution api,String path,String auth)throws Exception{
        var b=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+api.porta()+path));if(auth!=null)b.header("Authorization",auth);return http.send(b.GET().build(),HttpResponse.BodyHandlers.discarding()).statusCode();
    }
    private static int registrarCom(HttpClient http,ApiLocalExecution api,UUID op,String auth)throws Exception{
        var b=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+api.porta()+"/v1/diagnosticos/"+op+"/resultado"));if(auth!=null)b.header("Authorization",auth);
        return http.send(b.header("Content-Type","application/json").header("Idempotency-Key",UUID.randomUUID().toString()).POST(HttpRequest.BodyPublishers.ofString("{\"observacao\":\"Diagnóstico\",\"itens\":[{\"tipo\":\"PECA\",\"referenciaId\":1,\"quantidade\":1}]}")).build(),HttpResponse.BodyHandlers.discarding()).statusCode();
    }
}
