package br.com.dgcar.execution.adapter;

import br.com.dgcar.execution.domain.ItemDiagnostico;
import br.com.dgcar.execution.security.AutorizadorLocal;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.mongodb.MongoException;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Entrada experimental restrita ao loopback. */
public final class ApiLocalExecution implements AutoCloseable {
    private static final ObjectMapper JSON=JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
    private final HttpServer server;private final ExecutorService executor;
    private ApiLocalExecution(HttpServer server,ExecutorService executor){this.server=server;this.executor=executor;}
    public static ApiLocalExecution iniciar(MongoDiagnosticoRepository repo,int porta,AutorizadorLocal autorizador)throws IOException{
        return iniciar(repo,null,porta,autorizador);
    }
    public static ApiLocalExecution iniciar(MongoDiagnosticoRepository repo,MongoExecucaoRepository execucoes,int porta,AutorizadorLocal autorizador)throws IOException{
        return iniciar(repo,execucoes,porta,autorizador,false);
    }
    public static ApiLocalExecution iniciar(MongoDiagnosticoRepository repo,MongoExecucaoRepository execucoes,int porta,AutorizadorLocal autorizador,boolean conclusaoV2Habilitada)throws IOException{
        return iniciar(repo,execucoes,porta,autorizador,conclusaoV2Habilitada,"127.0.0.1");
    }
    public static ApiLocalExecution iniciar(MongoDiagnosticoRepository repo,MongoExecucaoRepository execucoes,int porta,AutorizadorLocal autorizador,boolean conclusaoV2Habilitada,String bind)throws IOException{
        return iniciar(repo,execucoes,porta,autorizador,conclusaoV2Habilitada,bind,null);
    }
    public static ApiLocalExecution iniciar(MongoDiagnosticoRepository repo,MongoExecucaoRepository execucoes,int porta,AutorizadorLocal autorizador,boolean conclusaoV2Habilitada,String bind,String segredoInterno)throws IOException{
        Objects.requireNonNull(repo);Objects.requireNonNull(autorizador);if(porta<0||porta>65535)throw new IllegalArgumentException("Porta inválida");
        if(segredoInterno!=null&&!segredoInterno.matches("[A-Za-z0-9_-]{32,256}"))throw new IllegalArgumentException("Credencial interna inválida");
        if(!"127.0.0.1".equals(bind)&&!"0.0.0.0".equals(bind))throw new IllegalArgumentException("Endereço de escuta inválido");
        var server=HttpServer.create(new InetSocketAddress(InetAddress.getByName(bind),porta),32);var executor=Executors.newFixedThreadPool(4);server.setExecutor(executor);
        server.createContext("/v1/",e->tratar(e,repo,execucoes,autorizador,conclusaoV2Habilitada));server.createContext("/v2/",e->tratar(e,repo,execucoes,autorizador,conclusaoV2Habilitada));server.createContext("/interno/v1/ordens/",e->responsavelInterno(e,execucoes,segredoInterno));server.start();return new ApiLocalExecution(server,executor);
    }
    private static void responsavelInterno(HttpExchange e,MongoExecucaoRepository repo,String segredo)throws IOException{
        try(e){String path=e.getRequestURI().getRawPath(),prefixo="/interno/v1/ordens/",sufixo="/responsavel";
            if(segredo==null||repo==null||!path.startsWith(prefixo)||!path.endsWith(sufixo)||e.getRequestURI().getRawQuery()!=null){responder(e,404,"{}");return;}
            if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
            var tokens=e.getRequestHeaders().get("X-DGCar-Service-Token");if(tokens==null||tokens.size()!=1||!java.security.MessageDigest.isEqual(segredo.getBytes(StandardCharsets.UTF_8),tokens.get(0).getBytes(StandardCharsets.UTF_8))){responder(e,401,"{}");return;}
            try{UUID os=uuid(path.substring(prefixo.length(),path.length()-sufixo.length()));String nome=repo.consultarNomeMaisRecente(os);var out=JSON.createObjectNode();if(nome==null)out.putNull("nome");else out.put("nome",nome);responder(e,200,out.toString());}
            catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(MongoException ex){responder(e,503,"{}");}
        }
    }
    public int porta(){return server.getAddress().getPort();}
    @Override public void close(){server.stop(0);executor.shutdownNow();}
    private static void tratar(HttpExchange e,MongoDiagnosticoRepository repo,MongoExecucaoRepository execucoes,AutorizadorLocal autorizador,boolean conclusaoV2Habilitada)throws IOException{
        try(e){
            try{
                String[] partes=e.getRequestURI().getPath().split("/",-1);
                if(partes.length==4&&"v1".equals(partes[1])&&"execucoes".equals(partes[2])&&"fila".equals(partes[3])){
                    if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
                    if(!autorizar(e,autorizador,false))return;if(execucoes==null){responder(e,503,"{}");return;}
                    UUID apos=null;String query=e.getRequestURI().getRawQuery();if(query!=null){if(!query.startsWith("apos=")||query.indexOf('&')>=0)throw new IllegalArgumentException();String valor=query.substring(5);apos=uuid(valor);if(!apos.toString().equals(valor))throw new IllegalArgumentException();}
                    var pagina=execucoes.fila(apos);var out=JSON.createObjectNode();var itens=out.putArray("execucoes");
                    for(var item:pagina.execucoes()){var n=itens.addObject().put("operacaoId",item.operacaoId().toString()).put("osId",item.osId().toString()).put("status",item.status()).put("aceitoEm",item.aceitoEm().toString());if(item.mecanicoNome()==null)n.putNull("mecanicoNome");else n.put("mecanicoNome",item.mecanicoNome());}
                    out.put("haMais",pagina.haMais());responder(e,200,out.toString());return;
                }
                if(partes.length==5&&"v1".equals(partes[1])&&"ordens".equals(partes[2])&&"execucoes".equals(partes[4])){
                    if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
                    if(!autorizar(e,autorizador,false))return;if(execucoes==null){responder(e,503,"{}");return;}
                    UUID os=uuid(partes[3]),apos=null;String query=e.getRequestURI().getRawQuery();if(query!=null){if(!query.startsWith("apos=")||query.indexOf('&')>=0)throw new IllegalArgumentException();String valor=query.substring(5);apos=uuid(valor);if(!apos.toString().equals(valor))throw new IllegalArgumentException();}
                    var pagina=execucoes.listarPorOs(os,apos);var out=JSON.createObjectNode();var itens=out.putArray("execucoes");
                    for(var item:pagina.execucoes()){var n=itens.addObject().put("operacaoId",item.operacaoId().toString()).put("status",item.status());if(item.mecanicoNome()==null)n.putNull("mecanicoNome");else n.put("mecanicoNome",item.mecanicoNome());}
                    out.put("haMais",pagina.haMais());responder(e,200,out.toString());return;
                }
                if(partes.length==5&&"v1".equals(partes[1])&&"execucoes".equals(partes[2])&&"responsavel".equals(partes[4])){
                    boolean escrita="PUT".equals(e.getRequestMethod());if(!escrita&&!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET, PUT");responder(e,405,"{}");return;}
                    if(!autorizar(e,autorizador,escrita))return;if(execucoes==null){responder(e,503,"{}");return;}if(e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException();UUID operacao=uuid(partes[3]);
                    if(!escrita){var responsavel=execucoes.consultarResponsavel(operacao);var resposta=JSON.createObjectNode();if(responsavel.nome()==null)resposta.putNull("nome");else resposta.put("nome",responsavel.nome());if(responsavel.operador()==null)resposta.putNull("operadorId");else resposta.put("operadorId",responsavel.operador().toString());responder(e,200,resposta.toString());return;}
                    String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}
                    var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID chave=uuid(keys.get(0)),operador=autorizador.identidadeAutorizada(e.getRequestHeaders().get("Authorization"),true);
                    byte[] body=e.getRequestBody().readNBytes(4097);if(body.length>4096){responder(e,413,"{}");return;}var n=JSON.readTree(body);if(n==null||!n.isObject()||n.size()!=1||!n.path("nome").isTextual())throw new IllegalArgumentException();
                    boolean alterada=execucoes.atribuirResponsavel(operacao,chave,operador,n.path("nome").textValue());responder(e,alterada?201:200,"{}");return;
                }
                if(partes.length==5&&("v1".equals(partes[1])||"v2".equals(partes[1]))&&"execucoes".equals(partes[2])&&"conclusao".equals(partes[4])){
                    if(!"POST".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","POST");responder(e,405,"{}");return;}
                    if(!autorizar(e,autorizador,true))return;
                    if("v2".equals(partes[1])&&!conclusaoV2Habilitada){responder(e,503,"{}");return;}
                    if(execucoes==null){responder(e,503,"{}");return;}
                    if(e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException();
                    String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}
                    var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();
                    UUID operacao=uuid(partes[3]),chave=uuid(keys.get(0)),responsavel=autorizador.identidadeAutorizada(e.getRequestHeaders().get("Authorization"),true);
                    byte[] body=e.getRequestBody().readNBytes(65537);if(body.length>65536){responder(e,413,"{}");return;}
                    JsonNode n=JSON.readTree(body);
                    if("v2".equals(partes[1])){
                        if(n==null||!n.isObject()||n.size()!=2||!n.path("observacao").isTextual()||!n.path("reservas").isArray()||n.path("reservas").size()>500)throw new IllegalArgumentException();
                        var reservas=new ArrayList<org.bson.Document>();int total=0;
                        for(var reserva:n.path("reservas")){
                            if(!reserva.isObject()||reserva.size()!=2||!reserva.path("reservaId").isTextual()||!reserva.path("pecas").isArray())throw new IllegalArgumentException();
                            String reservaId=uuid(reserva.path("reservaId").textValue()).toString();var itens=new ArrayList<org.bson.Document>();
                            if((total+=reserva.path("pecas").size())>500)throw new IllegalArgumentException();
                            for(var p:reserva.path("pecas")){if(!p.isObject()||p.size()!=2)throw new IllegalArgumentException();long id=numero(p,"pecaId"),qtd=numero(p,"quantidade");if(qtd>Integer.MAX_VALUE)throw new IllegalArgumentException();itens.add(new org.bson.Document("pecaId",id).append("quantidade",(int)qtd));}
                            reservas.add(new org.bson.Document("reservaId",reservaId).append("pecas",itens));
                        }
                        boolean criado=execucoes.concluirPorReserva(operacao,chave,responsavel,n.path("observacao").textValue(),reservas);
                        responder(e,criado?201:200,JSON.createObjectNode().put("operacaoId",operacao.toString()).put("status","CONCLUIDA").toString());return;
                    }
                    if(n==null||!n.isObject()||n.size()!=2||!n.path("observacao").isTextual()||!n.path("pecasUtilizadas").isArray()||n.path("pecasUtilizadas").size()>500)throw new IllegalArgumentException();
                    var pecas=new ArrayList<org.bson.Document>();for(var p:n.path("pecasUtilizadas")){if(!p.isObject()||p.size()!=2)throw new IllegalArgumentException();long id=numero(p,"pecaId"),qtd=numero(p,"quantidade");if(qtd>Integer.MAX_VALUE)throw new IllegalArgumentException();pecas.add(new org.bson.Document("pecaId",id).append("quantidade",(int)qtd));}
                    boolean criado=execucoes.concluir(operacao,chave,responsavel,n.path("observacao").textValue(),pecas);
                    responder(e,criado?201:200,JSON.createObjectNode().put("operacaoId",operacao.toString()).put("status","CONCLUIDA").toString());return;
                }
                if(partes.length==5&&"v1".equals(partes[1])&&"ordens".equals(partes[2])&&"diagnosticos".equals(partes[4])){
                    if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{\"erro\":\"Método não permitido\"}");return;}
                    if(!autorizar(e,autorizador,false))return;
                    UUID apos=null;String query=e.getRequestURI().getRawQuery();if(query!=null){if(!query.startsWith("apos=")||query.length()!=41)throw new IllegalArgumentException("Consulta inválida");apos=uuid(query.substring(5));}
                    UUID os=uuid(partes[3]);var pendentes=repo.pendentesPorOs(os,apos);var json=JSON.createObjectNode();var itens=json.putArray("pendentes");
                    for(int i=0;i<Math.min(100,pendentes.size());i++){var p=pendentes.get(i);itens.addObject().put("operacaoId",p.operacaoId().toString()).put("sagaId",p.sagaId().toString());}
                    json.put("haMais",pendentes.size()>100);responder(e,200,json.toString());return;
                }
                if(partes.length==6&&"v1".equals(partes[1])&&"ordens".equals(partes[2])&&"diagnosticos".equals(partes[4])&&"concluidos".equals(partes[5])){
                    if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}if(!autorizar(e,autorizador,false))return;
                    UUID os=uuid(partes[3]),apos=null;String query=e.getRequestURI().getRawQuery();if(query!=null){if(!query.startsWith("apos=")||query.length()!=41)throw new IllegalArgumentException();apos=uuid(query.substring(5));}
                    var encontrados=repo.concluidosPorOs(os,apos);var out=JSON.createObjectNode();var itens=out.putArray("diagnosticos");for(int i=0;i<Math.min(100,encontrados.size());i++){var d=encontrados.get(i);itens.addObject().put("operacaoId",d.operacaoId().toString()).put("diagnosticoId",d.diagnosticoId().toString());}out.put("haMais",encontrados.size()>100);responder(e,200,out.toString());return;
                }
                if(partes.length==5&&"v1".equals(partes[1])&&"diagnosticos".equals(partes[2])&&"resultado".equals(partes[4])){
                    if("GET".equals(e.getRequestMethod())){if(!autorizar(e,autorizador,false))return;if(e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException();var d=repo.consultarResultado(uuid(partes[3]));if(d==null){responder(e,404,"{}");return;}var out=JSON.createObjectNode().put("operacaoId",d.operacaoId().toString()).put("diagnosticoId",d.diagnosticoId().toString()).put("osId",d.osId().toString()).put("observacao",d.observacao());var itens=out.putArray("itens");for(var item:d.itens())itens.addObject().put("tipo",item.tipo().name()).put("referenciaId",item.referenciaId()).put("quantidade",item.quantidade());responder(e,200,out.toString());return;}
                    if(!"POST".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET, POST");responder(e,405,"{\"erro\":\"Método não permitido\"}");return;}
                    if(!autorizar(e,autorizador,true))return;
                    if(e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException("Consulta inválida");
                    String contentType=e.getRequestHeaders().getFirst("Content-Type");
                    if(contentType==null||!contentType.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{\"erro\":\"Envie application/json\"}");return;}
                    var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException("Chave obrigatória");
                    UUID operacao=uuid(partes[3]),chave=uuid(keys.get(0));
                    UUID resultado=UUID.nameUUIDFromBytes(("execution-diagnostico:"+operacao+":"+chave).getBytes(StandardCharsets.UTF_8));
                    byte[] body=e.getRequestBody().readNBytes(65537);if(body.length>65536){responder(e,413,"{\"erro\":\"Corpo excede limite\"}");return;}
                    JsonNode n=JSON.readTree(body);
                    if(n==null||!n.isObject()||n.size()<1||n.size()>2||!n.path("observacao").isTextual()||(n.size()==2&&!n.has("itens")))throw new IllegalArgumentException("Corpo inválido");
                    String obs=n.path("observacao").textValue();if(obs.isBlank()||obs.length()>2000)throw new IllegalArgumentException("Observação inválida");
                    var array=n.has("itens")?n.path("itens"):JSON.createArrayNode();if(!array.isArray()||array.size()>500)throw new IllegalArgumentException("Itens inválidos");
                    var itens=new ArrayList<ItemDiagnostico>();var unicos=new HashSet<String>();
                    for(var item:array){
                        if(!item.isObject()||item.size()!=3||!item.path("tipo").isTextual())throw new IllegalArgumentException("Item inválido");
                        var tipo=ItemDiagnostico.Tipo.valueOf(item.path("tipo").textValue());long ref=numero(item,"referenciaId"),qtd=numero(item,"quantidade");
                        if(qtd>Integer.MAX_VALUE||!unicos.add(tipo+":"+ref))throw new IllegalArgumentException("Item inválido");
                        itens.add(new ItemDiagnostico(tipo,ref,(int)qtd));
                    }
                    boolean criado=repo.registrar(operacao,resultado,obs,itens);
                    responder(e,criado?201:200,JSON.createObjectNode().put("operacaoId",operacao.toString()).put("diagnosticoId",resultado.toString()).toString());return;
                }
                responder(e,404,"{\"erro\":\"Recurso não encontrado\"}");
            }catch(MongoExecucaoRepository.NaoEncontrada ex){responder(e,404,"{}");}
             catch(MongoExecucaoRepository.Conflito ex){responder(e,409,"{}");}
             catch(MongoDiagnosticoRepository.NaoEncontrado ex){responder(e,404,"{\"erro\":\"Solicitação não encontrada\"}");}
             catch(MongoDiagnosticoRepository.ResultadoConflitante ex){responder(e,409,"{\"erro\":\"Diagnóstico já concluído com outro resultado\"}");}
             catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{\"erro\":\"Requisição inválida\"}");}
             catch(MongoException ex){responder(e,503,"{\"erro\":\"Serviço temporariamente indisponível\"}");}
        }
    }
    private static boolean autorizar(HttpExchange e,AutorizadorLocal autorizador,boolean escrita)throws IOException{
        var resultado=autorizador.autorizar(e.getRequestHeaders().get("Authorization"),escrita);
        if(resultado==AutorizadorLocal.Resultado.NAO_AUTENTICADO){e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,401,"{\"erro\":\"Token inválido\"}");return false;}
        if(resultado==AutorizadorLocal.Resultado.PROIBIDO){responder(e,403,"{\"erro\":\"Acesso negado\"}");return false;}
        return true;
    }
    private static UUID uuid(String s){UUID id=UUID.fromString(s);if(!id.toString().equalsIgnoreCase(s))throw new IllegalArgumentException("UUID inválido");return id;}
    private static long numero(JsonNode n,String campo){var v=n.path(campo);if(!v.isIntegralNumber()||!v.canConvertToLong()||v.longValue()<=0)throw new IllegalArgumentException("Número inválido");return v.longValue();}
    private static void responder(HttpExchange e,int status,String texto)throws IOException{
        byte[] bytes=texto.getBytes(StandardCharsets.UTF_8);e.getResponseHeaders().set("Content-Type","application/json; charset=utf-8");e.getResponseHeaders().set("Cache-Control","no-store");
        e.sendResponseHeaders(status,bytes.length);try(var out=e.getResponseBody()){out.write(bytes);}
    }
}
