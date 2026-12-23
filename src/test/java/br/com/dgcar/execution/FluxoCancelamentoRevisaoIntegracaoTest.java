package br.com.dgcar.execution;

import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.rabbitmq.client.ConnectionFactory;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.net.URI;
import java.net.ServerSocket;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Cenário opt-in que usa os JARs reais e bancos isolados. */
@Testcontainers
@EnabledIfSystemProperty(named="dgcar.fluxo.cancelamento",matches="true")
class FluxoCancelamentoRevisaoIntegracaoTest {
    @Container static final PostgreSQLContainer<?> os=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final PostgreSQLContainer<?> catalog=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final PostgreSQLContainer<?> billing=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final PostgreSQLContainer<?> customer=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final PostgreSQLContainer<?> identity=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final GenericContainer<?> mongo=new GenericContainer<>("mongo:7.0").withExposedPorts(27017).waitingFor(Wait.forListeningPort());
    @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));

    @Test void pausaCancelamentoEComplementoAprovado(@TempDir Path temporario)throws Exception {
        var dbOs=fonte(os);var dbCatalog=fonte(catalog);var dbBilling=fonte(billing);var dbCustomer=fonte(customer);var dbIdentity=fonte(identity);
        String mongoUri="mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true";
        String rabbitUri="amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672);
        var factory=new ConnectionFactory();factory.setUri(rabbitUri);
        var processos=new ArrayList<Process>();
        var gerador=java.security.KeyPairGenerator.getInstance("RSA");gerador.initialize(2048);var par=gerador.generateKeyPair();
        var chavePublica=temporario.resolve("publica.pem");var chavePrivada=temporario.resolve("privada.pem");
        java.nio.file.Files.writeString(chavePublica,"-----BEGIN PUBLIC KEY-----\n"+java.util.Base64.getMimeEncoder(64,new byte[]{'\n'}).encodeToString(par.getPublic().getEncoded())+"\n-----END PUBLIC KEY-----\n");
        java.nio.file.Files.writeString(chavePrivada,"-----BEGIN PRIVATE KEY-----\n"+java.util.Base64.getMimeEncoder(64,new byte[]{'\n'}).encodeToString(par.getPrivate().getEncoded())+"\n-----END PRIVATE KEY-----\n");
        int porta,portaExecution,portaCustomer,portaIdentity,portaBilling,portaPagamento,portaEmulador;try(var a=new ServerSocket(0,1,java.net.InetAddress.getByName("127.0.0.1"));var b=new ServerSocket(0,1,java.net.InetAddress.getByName("127.0.0.1"));var c=new ServerSocket(0,1,java.net.InetAddress.getByName("127.0.0.1"));var d=new ServerSocket(0,1,java.net.InetAddress.getByName("127.0.0.1"));var e=new ServerSocket(0,1,java.net.InetAddress.getByName("127.0.0.1"));var f=new ServerSocket(0,1,java.net.InetAddress.getByName("127.0.0.1"));var g=new ServerSocket(0,1,java.net.InetAddress.getByName("127.0.0.1"))){porta=a.getLocalPort();portaExecution=b.getLocalPort();portaCustomer=c.getLocalPort();portaIdentity=d.getLocalPort();portaBilling=e.getLocalPort();portaPagamento=f.getLocalPort();portaEmulador=g.getLocalPort();}
        int portaCatalog;try(var socket=new ServerSocket(0,1,java.net.InetAddress.getByName("127.0.0.1"))){portaCatalog=socket.getLocalPort();}System.setProperty("dgcar.test.catalog.port",Integer.toString(portaCatalog));
        try(var conn=factory.newConnection();var canal=conn.createChannel()){
            processos.add(iniciar("OS",os,System.getProperty("dgcar.os.jar"),rabbitUri,mongoUri,porta,portaExecution,portaCustomer,chavePublica));
            processos.add(iniciar("CATALOG",catalog,System.getProperty("dgcar.catalog.jar"),rabbitUri,mongoUri,porta,portaExecution,portaCustomer,chavePublica));
            processos.add(iniciarBilling(System.getProperty("dgcar.billing.jar"),rabbitUri,porta,portaBilling,chavePublica,portaPagamento,portaEmulador));
            processos.add(iniciar("EXECUTION",null,System.getProperty("dgcar.execution.jar"),rabbitUri,mongoUri,porta,portaExecution,portaCustomer,chavePublica));
            processos.add(iniciar("CUSTOMER",customer,System.getProperty("dgcar.customer.jar"),rabbitUri,mongoUri,porta,portaExecution,portaCustomer,chavePublica));
            String jarIdentity=System.getProperty("dgcar.identity.jar");processos.add(iniciarIdentity(jarIdentity,portaIdentity,chavePrivada,rabbitUri));
            processos.add(iniciarEmulador(temporario,portaPagamento,portaEmulador));
            aguardar(120,()->tabela(dbOs,"os_precos_recebidos")&&tabela(dbCatalog,"catalog_consultas_precos")&&tabela(dbBilling,"billing_solicitacoes")&&tabela(dbCustomer,"customer_veiculos")&&tabela(dbIdentity,"identity_contas"),"Migrations não concluíram");
            try(var c=dbCatalog.getConnection();var q=c.createStatement()){
                q.execute("INSERT INTO catalog_itens(tipo,referencia_id,versao) VALUES ('PECA',1,1),('SERVICO',2,1)");
                q.execute("INSERT INTO catalog_item_versoes(tipo,referencia_id,versao,descricao,preco_unitario,ativo) VALUES ('PECA',1,1,'Filtro',20.30,true),('SERVICO',2,1,'Troca',70.00,true)");
                q.execute("INSERT INTO catalog_pecas(id,quantidade_estoque) VALUES (1,10)");
            }
            var http=HttpClient.newHttpClient();
            aguardar(120,()->identityPronto(http,portaIdentity),"API local do Identity não iniciou");
            provisionarClientes(System.getProperty("dgcar.customer.jar"),dbCustomer);
            provisionarIdentidades(jarIdentity,dbIdentity);
            aguardar(120,()->clientesAtivos(dbIdentity),"Identity não recebeu status dos clientes");
            assertEquals(401,login(http,portaIdentity,"atendente","senha-incorreta").statusCode());
            var loginAtendente=login(http,portaIdentity,"atendente","senha-atendente-teste");var loginMecanico=login(http,portaIdentity,"mecanico","senha-mecanico-teste");
            assertEquals(200,loginAtendente.statusCode());assertEquals(200,loginMecanico.statusCode());
            String token="Bearer "+new ObjectMapper().readTree(loginAtendente.body()).path("accessToken").asText();
            String tokenMecanico="Bearer "+new ObjectMapper().readTree(loginMecanico.body()).path("accessToken").asText();
            var loginCliente=login(http,portaIdentity,"cliente","senha-cliente-teste");var loginOutro=login(http,portaIdentity,"outro","senha-outro-teste");assertEquals(200,loginCliente.statusCode());assertEquals(200,loginOutro.statusCode());
            String tokenCliente="Bearer "+new ObjectMapper().readTree(loginCliente.body()).path("accessToken").asText();String tokenOutro="Bearer "+new ObjectMapper().readTree(loginOutro.body()).path("accessToken").asText();
            aguardar(120,()->{if(!processos.get(0).isAlive())throw new IllegalStateException("OS encerrou antes de responder; consulte target/os-cancelamento-process.log");return httpPronto(http,porta);},"API local do OS não iniciou; consulte target/os-cancelamento-process.log");
            aguardar(120,()->customerPronto(http,portaCustomer,token),"API local do Customer não iniciou");
            FluxoBddCoordenacao.marco("ambiente");
            var request=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/v1/ordens")).header("Authorization",token).header("Content-Type","application/json").header("Idempotency-Key",UUID.randomUUID().toString()).POST(HttpRequest.BodyPublishers.ofString("{\"clienteId\":1,\"veiculoId\":1}")).build();
            var customerProcesso=processos.remove(4);customerProcesso.destroy();assertTrue(customerProcesso.waitFor(10,TimeUnit.SECONDS),"Customer não encerrou");
            assertEquals(503,http.send(request,HttpResponse.BodyHandlers.ofString()).statusCode());
            assertEquals(0,contar(dbOs,"os_ordens"));assertEquals(0,contar(dbOs,"os_sagas"));assertEquals(0,contar(dbOs,"os_aberturas"));assertEquals(0,contar(dbOs,"os_outbox"));
            processos.add(iniciar("CUSTOMER",customer,System.getProperty("dgcar.customer.jar"),rabbitUri,mongoUri,porta,portaExecution,portaCustomer,chavePublica));
            aguardar(120,()->customerPronto(http,portaCustomer,token),"API local do Customer não reiniciou");
            var aberta=http.send(request,HttpResponse.BodyHandlers.ofString());assertEquals(201,aberta.statusCode());
            var dados=new ObjectMapper().readTree(aberta.body());UUID osId=UUID.fromString(dados.path("osId").asText()),saga=UUID.fromString(dados.path("sagaId").asText());
            FluxoBddCoordenacao.marco("aberta");
            var inicioDiagnostico=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/v1/ordens/"+osId+"/iniciar-diagnostico"))
                .header("Authorization",tokenMecanico).header("Idempotency-Key",UUID.randomUUID().toString())
                .method("PATCH",HttpRequest.BodyPublishers.noBody()).build();
            assertEquals(202,http.send(inicioDiagnostico,HttpResponse.BodyHandlers.ofString()).statusCode());
            String caminho="http://127.0.0.1:"+portaExecution+"/v1/ordens/"+osId+"/diagnosticos";
            aguardar(120,()->temPendente(http,caminho,tokenMecanico),"Execution não recebeu solicitação");
            var pendentes=http.send(HttpRequest.newBuilder(URI.create(caminho)).header("Authorization",tokenMecanico).GET().build(),HttpResponse.BodyHandlers.ofString());
            var operacao=UUID.fromString(new ObjectMapper().readTree(pendentes.body()).path("pendentes").get(0).path("operacaoId").asText());
            var registro=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+portaExecution+"/v1/diagnosticos/"+operacao+"/resultado"))
                .header("Authorization",tokenMecanico).header("Content-Type","application/json").header("Idempotency-Key",UUID.randomUUID().toString())
                .POST(HttpRequest.BodyPublishers.ofString("{\"observacao\":\"Trocar filtro\",\"itens\":[{\"tipo\":\"PECA\",\"referenciaId\":1,\"quantidade\":2},{\"tipo\":\"SERVICO\",\"referenciaId\":2,\"quantidade\":1}]}")).build();
            assertEquals(201,http.send(registro,HttpResponse.BodyHandlers.ofString()).statusCode());assertEquals(200,http.send(registro,HttpResponse.BodyHandlers.ofString()).statusCode());
            aguardar(120,()->idOrcamento(dbBilling,osId)>0,"Billing não criou o orçamento");long id=idOrcamento(dbBilling,osId);
            aguardar(120,()->vinculado(dbOs,saga,id),"Orçamento não foi associado à Saga");
            try(var c=dbBilling.getConnection();var q=c.prepareStatement("SELECT tipo,referencia_id,quantidade,preco_unitario FROM billing_orcamento_itens WHERE orcamento_id=? ORDER BY tipo")){
                q.setLong(1,id);try(var r=q.executeQuery()){
                    assertTrue(r.next());assertEquals("PECA",r.getString(1));assertEquals(1,r.getLong(2));assertEquals(2,r.getInt(3));assertEquals(0,new BigDecimal("20.30").compareTo(r.getBigDecimal(4)));
                    assertTrue(r.next());assertEquals("SERVICO",r.getString(1));assertEquals(2,r.getLong(2));assertEquals(1,r.getInt(3));assertEquals(0,new BigDecimal("70.00").compareTo(r.getBigDecimal(4)));assertFalse(r.next());
                }
            }
            var json=new ObjectMapper();String solicitacao=solicitacao(dbOs,saga);String evento=evento(dbBilling,id);
            canal.basicPublish("dgcar.comandos.v1","billing.orcamento.solicitar.v2",null,solicitacao.getBytes(StandardCharsets.UTF_8));
            var conflitante=(ObjectNode)json.readTree(solicitacao);((ObjectNode)conflitante.path("payload").path("itens").get(0)).put("quantidade",9);
            canal.basicPublish("dgcar.comandos.v1","billing.orcamento.solicitar.v2",null,conflitante.toString().getBytes(StandardCharsets.UTF_8));
            aguardar(60,()->canal.queueDeclarePassive("billing.orcamento.falhas.v2").getMessageCount()==1,"Comando conflitante não foi tratado");
            canal.basicPublish("dgcar.eventos.v1","billing.orcamento.v2",null,evento.getBytes(StandardCharsets.UTF_8));
            var divergente=(ObjectNode)json.readTree(evento);divergente.put("messageId",UUID.randomUUID().toString());divergente.put("causationId",UUID.randomUUID().toString());
            canal.basicPublish("dgcar.eventos.v1","billing.orcamento.v2",null,divergente.toString().getBytes(StandardCharsets.UTF_8));
            aguardar(60,()->canal.queueDeclarePassive("os.billing.falhas.v2").getMessageCount()==1,"Evento divergente não foi tratado");
            assertEquals(1,contar(dbBilling,"billing_orcamentos"));assertEquals(1,contar(dbBilling,"billing_solicitacoes"));assertTrue(vinculado(dbOs,saga,id));
            String url="http://127.0.0.1:"+portaBilling+"/v1/orcamentos/"+id;
            assertEquals(404,http.send(HttpRequest.newBuilder(URI.create(url)).header("Authorization",tokenOutro).GET().build(),HttpResponse.BodyHandlers.discarding()).statusCode());
            assertEquals(200,http.send(HttpRequest.newBuilder(URI.create(url)).header("Authorization",tokenCliente).GET().build(),HttpResponse.BodyHandlers.discarding()).statusCode());
            var decisao=HttpRequest.newBuilder(URI.create(url+"/decisao")).header("Authorization",tokenCliente).header("Idempotency-Key",UUID.randomUUID().toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString("{\"decisao\":\"APROVADO\",\"versao\":1}")).build();
            assertEquals(201,http.send(decisao,HttpResponse.BodyHandlers.ofString()).statusCode());assertEquals(200,http.send(decisao,HttpResponse.BodyHandlers.ofString()).statusCode());
            aguardar(120,()->reservaEncaminhada(dbOs,dbCatalog,saga),"Reserva integral ou aceite de execução ausente");
            FluxoBddCoordenacao.marco("execucao");
            UUID execucao=operacaoExecucao(dbOs,saga);
            var pedidoComplemento=post("http://127.0.0.1:"+porta+"/v1/ordens/"+osId+"/diagnostico-complementar",token,"{\"motivo\":\"Diagnóstico adicional necessário\"}");assertEquals(202,http.send(pedidoComplemento,HttpResponse.BodyHandlers.ofString()).statusCode());assertEquals(200,http.send(pedidoComplemento,HttpResponse.BodyHandlers.ofString()).statusCode());
            aguardar(120,()->temPendente(http,caminho,tokenMecanico),"Execution não recebeu diagnóstico complementar");
            var complementoPendente=http.send(HttpRequest.newBuilder(URI.create(caminho)).header("Authorization",tokenMecanico).GET().build(),HttpResponse.BodyHandlers.ofString());UUID operacaoComplementar=UUID.fromString(json.readTree(complementoPendente.body()).path("pendentes").get(0).path("operacaoId").asText());
            var diagnosticoComplementar=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+portaExecution+"/v1/diagnosticos/"+operacaoComplementar+"/resultado")).header("Authorization",tokenMecanico).header("Content-Type","application/json").header("Idempotency-Key",UUID.randomUUID().toString()).POST(HttpRequest.BodyPublishers.ofString("{\"observacao\":\"Diagnóstico complementar\",\"itens\":[{\"tipo\":\"PECA\",\"referenciaId\":1,\"quantidade\":9}]}" )).build();assertEquals(201,http.send(diagnosticoComplementar,HttpResponse.BodyHandlers.ofString()).statusCode());
            aguardar(120,()->ultimoOrcamento(dbBilling,osId)>id,"Billing não criou orçamento complementar");long complemento=ultimoOrcamento(dbBilling,osId);
            aguardar(120,()->vinculado(dbOs,saga,complemento,2),"Complemento não foi associado à Saga");
            try(var c=dbBilling.getConnection();var q=c.prepareStatement("SELECT o.versao,i.quantidade,i.preco_unitario FROM billing_orcamentos o JOIN billing_orcamento_itens i ON i.orcamento_id=o.id WHERE o.id=? AND i.tipo='PECA' AND i.referencia_id=1")){q.setLong(1,complemento);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(2,r.getInt(1));assertEquals(9,r.getInt(2));assertEquals(0,new BigDecimal("20.30").compareTo(r.getBigDecimal(3)));assertFalse(r.next());}}
            var aprovarComplemento=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+portaBilling+"/v1/orcamentos/"+complemento+"/decisao")).header("Authorization",tokenCliente).header("Idempotency-Key",UUID.randomUUID().toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString("{\"decisao\":\"APROVADO\",\"versao\":2}")).build();
            assertEquals(201,http.send(aprovarComplemento,HttpResponse.BodyHandlers.ofString()).statusCode());aguardar(120,()->"AGUARDANDO_PECAS".equals(statusOs(dbOs,osId)),"Falta de peças do complemento não chegou");
            var conclusao=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+portaExecution+"/v1/execucoes/"+execucao+"/conclusao")).header("Authorization",tokenMecanico).header("Idempotency-Key",UUID.randomUUID().toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString("{\"observacao\":\"Reparo concluído\",\"pecasUtilizadas\":[{\"pecaId\":1,\"quantidade\":2}]}")).build();
            assertEquals(409,http.send(conclusao,HttpResponse.BodyHandlers.ofString()).statusCode());
            String base="http://127.0.0.1:"+porta+"/v1/ordens/"+osId+"/cancelamento";
            assertEquals(202,http.send(post(base,token,"{\"motivo\":\"Peças indisponíveis\"}"),HttpResponse.BodyHandlers.ofString()).statusCode());
            aguardar(120,()->"CANCELADA".equals(statusOs(dbOs,osId)),"Cancelamento da execução pausada não terminou");
            var consulta=http.send(HttpRequest.newBuilder(URI.create(base)).header("Authorization",token).GET().build(),HttpResponse.BodyHandlers.ofString());
            assertEquals(200,consulta.statusCode());assertEquals("CONCLUIDA",json.readTree(consulta.body()).path("estado").asText());
            try(var c=dbCatalog.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT quantidade_estoque,quantidade_reservada FROM catalog_pecas WHERE id=1")){assertTrue(r.next());assertEquals(10,r.getInt(1));assertEquals(0,r.getInt(2));}
            // Uma segunda OS confirma o caminho positivo do complemento com reserva disponível.
            var segunda=http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/v1/ordens")).header("Authorization",token).header("Content-Type","application/json").header("Idempotency-Key",UUID.randomUUID().toString()).POST(HttpRequest.BodyPublishers.ofString("{\"clienteId\":1,\"veiculoId\":1}")).build(),HttpResponse.BodyHandlers.ofString());assertEquals(201,segunda.statusCode());var segundaDados=json.readTree(segunda.body());UUID os2=UUID.fromString(segundaDados.path("osId").asText()),saga2=UUID.fromString(segundaDados.path("sagaId").asText());
            var iniciarSegunda=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/v1/ordens/"+os2+"/iniciar-diagnostico")).header("Authorization",tokenMecanico).header("Idempotency-Key",UUID.randomUUID().toString()).method("PATCH",HttpRequest.BodyPublishers.noBody()).build();assertEquals(202,http.send(iniciarSegunda,HttpResponse.BodyHandlers.ofString()).statusCode());
            String caminho2="http://127.0.0.1:"+portaExecution+"/v1/ordens/"+os2+"/diagnosticos";aguardar(120,()->temPendente(http,caminho2,tokenMecanico),"Diagnóstico inicial da segunda OS ausente");
            var pendente2=http.send(HttpRequest.newBuilder(URI.create(caminho2)).header("Authorization",tokenMecanico).GET().build(),HttpResponse.BodyHandlers.ofString());UUID op2=UUID.fromString(json.readTree(pendente2.body()).path("pendentes").get(0).path("operacaoId").asText());
            assertEquals(201,http.send(post("http://127.0.0.1:"+portaExecution+"/v1/diagnosticos/"+op2+"/resultado",tokenMecanico,"{\"observacao\":\"Diagnóstico inicial\",\"itens\":[{\"tipo\":\"PECA\",\"referenciaId\":1,\"quantidade\":2}]}"),HttpResponse.BodyHandlers.ofString()).statusCode());
            aguardar(120,()->idOrcamento(dbBilling,os2)>0,"Orçamento inicial da segunda OS ausente");long inicial2=idOrcamento(dbBilling,os2);aguardar(120,()->vinculado(dbOs,saga2,inicial2),"Orçamento inicial não vinculado");assertEquals(201,http.send(post("http://127.0.0.1:"+portaBilling+"/v1/orcamentos/"+inicial2+"/decisao",tokenCliente,"{\"decisao\":\"APROVADO\",\"versao\":1}"),HttpResponse.BodyHandlers.ofString()).statusCode());aguardar(120,()->reservaEncaminhada(dbOs,dbCatalog,saga2),"Execução inicial da segunda OS ausente");
            assertEquals(202,http.send(post("http://127.0.0.1:"+porta+"/v1/ordens/"+os2+"/diagnostico-complementar",token,"{\"motivo\":\"Necessidade adicional\"}"),HttpResponse.BodyHandlers.ofString()).statusCode());aguardar(120,()->temPendente(http,caminho2,tokenMecanico),"Diagnóstico complementar da segunda OS ausente");
            var pendenteComplementar=http.send(HttpRequest.newBuilder(URI.create(caminho2)).header("Authorization",tokenMecanico).GET().build(),HttpResponse.BodyHandlers.ofString());UUID opComplemento2=UUID.fromString(json.readTree(pendenteComplementar.body()).path("pendentes").get(0).path("operacaoId").asText());assertEquals(201,http.send(post("http://127.0.0.1:"+portaExecution+"/v1/diagnosticos/"+opComplemento2+"/resultado",tokenMecanico,"{\"observacao\":\"Item adicional\",\"itens\":[{\"tipo\":\"PECA\",\"referenciaId\":1,\"quantidade\":1}]}"),HttpResponse.BodyHandlers.ofString()).statusCode());
            aguardar(120,()->ultimoOrcamento(dbBilling,os2)>inicial2,"Complemento da segunda OS ausente");long orcamento2=ultimoOrcamento(dbBilling,os2);aguardar(120,()->vinculado(dbOs,saga2,orcamento2,2),"Complemento não vinculado");assertEquals(201,http.send(post("http://127.0.0.1:"+portaBilling+"/v1/orcamentos/"+orcamento2+"/decisao",tokenCliente,"{\"decisao\":\"APROVADO\",\"versao\":2}"),HttpResponse.BodyHandlers.ofString()).statusCode());
            aguardar(120,()->duasReservasEmExecucao(dbOs,saga2),"Complemento aprovado não retornou à execução");
            boolean testarRecusaRetomada=Boolean.getBoolean("dgcar.fluxo.v2.recusaRetomada"),testarCompensacao=Boolean.getBoolean("dgcar.fluxo.v2.compensacao")||testarRecusaRetomada;
            if(testarCompensacao){
                assertEquals(202,http.send(post("http://127.0.0.1:"+porta+"/v1/ordens/"+os2+"/diagnostico-complementar",token,"{\"motivo\":\"Segundo complemento\"}"),HttpResponse.BodyHandlers.ofString()).statusCode());
                aguardar(120,()->temPendente(http,caminho2,tokenMecanico),"Segundo diagnóstico complementar ausente");var pendenteExtra=http.send(HttpRequest.newBuilder(URI.create(caminho2)).header("Authorization",tokenMecanico).GET().build(),HttpResponse.BodyHandlers.ofString());UUID opExtra=UUID.fromString(json.readTree(pendenteExtra.body()).path("pendentes").get(0).path("operacaoId").asText());
                assertEquals(201,http.send(post("http://127.0.0.1:"+portaExecution+"/v1/diagnosticos/"+opExtra+"/resultado",tokenMecanico,"{\"observacao\":\"Outro item\",\"itens\":[{\"tipo\":\"PECA\",\"referenciaId\":1,\"quantidade\":1}]}"),HttpResponse.BodyHandlers.ofString()).statusCode());
                aguardar(120,()->ultimoOrcamento(dbBilling,os2)>orcamento2,"Terceiro orçamento ausente");long orcamentoExtra=ultimoOrcamento(dbBilling,os2);aguardar(120,()->vinculado(dbOs,saga2,orcamentoExtra,3),"Terceiro orçamento não vinculado");assertEquals(201,http.send(post("http://127.0.0.1:"+portaBilling+"/v1/orcamentos/"+orcamentoExtra+"/decisao",tokenCliente,"{\"decisao\":\"APROVADO\",\"versao\":3}"),HttpResponse.BodyHandlers.ofString()).statusCode());
                aguardar(120,()->reservasEmExecucao(dbOs,saga2,3),"Terceira execução não foi aceita");
            }
            // A execução atual conclui em v2 enquanto o comando de pausa está retido.
            UUID execAtual2=operacaoExecucao(dbOs,saga2);var reservas2=new ArrayList<UUID>();try(var c=dbOs.getConnection();var q=c.prepareStatement("SELECT reserva_id FROM os_reservas_confirmadas WHERE saga_id=? ORDER BY orcamento_id")){q.setObject(1,saga2);try(var r=q.executeQuery()){while(r.next())reservas2.add(r.getObject(1,UUID.class));}}assertEquals(testarCompensacao?3:2,reservas2.size());
            Process executionV2=processos.get(3);executionV2.destroy();assertTrue(executionV2.waitFor(30,TimeUnit.SECONDS));
            assertEquals(202,http.send(post("http://127.0.0.1:"+porta+"/v1/ordens/"+os2+"/diagnostico-complementar",token,"{\"motivo\":\"Revisão adicional\"}"),HttpResponse.BodyHandlers.ofString()).statusCode());
            var pausasV2=new ArrayList<com.rabbitmq.client.GetResponse>();aguardar(120,()->{var resposta=canal.basicGet("execution.pausa.comandos.v1",false);if(resposta!=null)pausasV2.add(resposta);return pausasV2.size()==(testarCompensacao?3:2);},"Pausas da segunda OS não chegaram");
            com.rabbitmq.client.GetResponse atualV2=null,anteriorV2=null;var anterioresV2=new ArrayList<com.rabbitmq.client.GetResponse>();for(var pausa:pausasV2){if(execAtual2.toString().equals(json.readTree(pausa.getBody()).path("payload").path("executionOperationId").asText()))atualV2=pausa;else {anteriorV2=pausa;anterioresV2.add(pausa);}}assertNotNull(atualV2);assertNotNull(anteriorV2);
            UUID execAnterior2=UUID.fromString(json.readTree(anteriorV2.getBody()).path("payload").path("executionOperationId").asText());
            processos.set(3,iniciar("EXECUTION",null,System.getProperty("dgcar.execution.jar"),rabbitUri,mongoUri,porta,portaExecution,portaCustomer,chavePublica));aguardar(120,()->httpExecutionPronto(http,portaExecution,os2,tokenMecanico),"Execution não reiniciou");
            for(var anterior:anterioresV2)canal.basicNack(anterior.getEnvelope().getDeliveryTag(),false,true);aguardar(120,()->quantidadePausas(dbOs,saga2,"PAUSADA")==anterioresV2.size(),"Pausas anteriores não confirmadas");
            var conclusaoV2=json.createObjectNode().put("observacao","Reparo concluído");var partesV2=conclusaoV2.putArray("reservas");for(int i=0;i<reservas2.size();i++){var pecas=partesV2.addObject().put("reservaId",reservas2.get(i).toString()).putArray("pecas");if(i==0)pecas.addObject().put("pecaId",1).put("quantidade",1);}String corpoV2=conclusaoV2.toString();
            assertEquals(201,http.send(post("http://127.0.0.1:"+portaExecution+"/v2/execucoes/"+execAtual2+"/conclusao",tokenMecanico,corpoV2),HttpResponse.BodyHandlers.ofString()).statusCode());
            aguardar(120,()->conclusaoPendente(dbOs,saga2)!=null,"Conclusão v2 não foi preservada");UUID conclusao2=conclusaoPendente(dbOs,saga2);canal.basicNack(atualV2.getEnvelope().getDeliveryTag(),false,true);
            aguardar(120,()->"REVISAO_PAUSA_COMPLEMENTO".equals(etapaSaga(dbOs,saga2))&&quantidadePausas(dbOs,saga2,"RETOMADA")==anterioresV2.size(),"Recusa e retomada não chegaram");
            boolean testarRecusa=Boolean.getBoolean("dgcar.fluxo.v2.recusa"),testarInterrupcao=Boolean.getBoolean("dgcar.fluxo.v2.recusaInterrupcao");
            if(testarRecusa||testarInterrupcao||testarCompensacao){Process anterior=processos.get(3);anterior.destroy();assertTrue(anterior.waitFor(30,TimeUnit.SECONDS));}
            else {Process anterior=processos.get(1);anterior.destroy();assertTrue(anterior.waitFor(30,TimeUnit.SECONDS));}
            var recuperar2=post("http://127.0.0.1:"+porta+"/v1/ordens/"+os2+"/diagnostico-complementar/recuperar-conclusao",token,"{\"conclusaoId\":\""+conclusao2+"\",\"motivo\":\"Conclusão conferida\"}");assertEquals(202,http.send(recuperar2,HttpResponse.BodyHandlers.ofString()).statusCode());assertEquals(200,http.send(recuperar2,HttpResponse.BodyHandlers.ofString()).statusCode());
            if(testarCompensacao){
                var novasPausas=new ArrayList<com.rabbitmq.client.GetResponse>();aguardar(120,()->{var r=canal.basicGet("execution.pausa.comandos.v1",false);if(r!=null)novasPausas.add(r);return novasPausas.size()==2;},"Pausas de recuperação não chegaram");
                UUID execPausar=UUID.fromString(json.readTree(novasPausas.get(0).getBody()).path("payload").path("executionOperationId").asText()),execRecusar=UUID.fromString(json.readTree(novasPausas.get(1).getBody()).path("payload").path("executionOperationId").asText());
                processos.set(3,iniciar("EXECUTION",null,System.getProperty("dgcar.execution.jar"),rabbitUri,mongoUri,porta,portaExecution,portaCustomer,chavePublica));aguardar(120,()->httpExecutionPronto(http,portaExecution,os2,tokenMecanico),"Execution não reiniciou");
                canal.basicNack(novasPausas.get(0).getEnvelope().getDeliveryTag(),false,true);aguardar(120,()->estadoPreparacao(dbOs,saga2,execPausar,"PAUSADA"),"Primeira pausa não foi confirmada");
                if(testarRecusaRetomada){
                    var interrupcaoConcorrente=json.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type","SolicitarInterrupcao").put("version",1).put("occurredAt",java.time.Instant.now().toString()).put("correlationId",UUID.randomUUID().toString()).put("sagaId",saga2.toString()).put("osId",os2.toString());interrupcaoConcorrente.putObject("payload").put("executionOperationId",execPausar.toString());
                    canal.basicPublish("dgcar.comandos.v1","execution.interrupcao.solicitar.v1",null,interrupcaoConcorrente.toString().getBytes(StandardCharsets.UTF_8));aguardar(120,()->"INTERROMPIDA".equals(statusExecucao(mongoUri,execPausar)),"Interrupção concorrente não foi aplicada");
                }
                assertEquals(201,http.send(post("http://127.0.0.1:"+portaExecution+"/v1/execucoes/"+execRecusar+"/conclusao",tokenMecanico,"{\"observacao\":\"Outra conclusão concorrente\",\"pecasUtilizadas\":[]}"),HttpResponse.BodyHandlers.ofString()).statusCode());aguardar(120,()->outraConclusao(dbOs,saga2,conclusao2),"Conclusão concorrente não chegou");
                canal.basicNack(novasPausas.get(1).getEnvelope().getDeliveryTag(),false,true);String estadoEsperado=testarRecusaRetomada?"RETOMADA_RECUSADA":"RETOMADA";aguardar(120,()->preparacaoV2(dbOs,saga2,"DIVERGENTE","RECUSADA")&&estadoPreparacao(dbOs,saga2,execPausar,estadoEsperado),"Resultado da compensação não chegou");
                assertEquals(testarRecusaRetomada?"INTERROMPIDA":"ACEITA",statusExecucao(mongoUri,execPausar));assertEquals("AGUARDANDO_CONCILIACAO",statusOs(dbOs,os2));assertEquals(0,quantidadeSaga(dbOs,"os_fechamentos_multiplos",saga2));assertEquals(0,quantidadeSaga(dbBilling,"billing_cobrancas_consolidadas",saga2));
                var consultaCompensacao=http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/v1/ordens/"+os2+"/diagnostico-complementar/pausas")).header("Authorization",token).GET().build(),HttpResponse.BodyHandlers.ofString());assertEquals(200,consultaCompensacao.statusCode());var preparacaoConsulta=json.readTree(consultaCompensacao.body()).path("preparacoesV2").get(0);assertEquals("DIVERGENTE",preparacaoConsulta.path("estado").asText());boolean encontrado=false;for(var item:preparacaoConsulta.path("execucoes")){if(execPausar.toString().equals(item.path("execucaoId").asText())){encontrado=true;assertEquals(estadoEsperado,item.path("estado").asText());assertEquals(testarRecusaRetomada?"RetomadaRecusada":"ExecucaoRetomada",item.path("eventoRetomada").path("type").asText());}}assertTrue(encontrado);return;
            }
            if(testarRecusa){
                var pausaRecuperacao=new com.rabbitmq.client.GetResponse[1];aguardar(120,()->{pausaRecuperacao[0]=canal.basicGet("execution.pausa.comandos.v1",false);return pausaRecuperacao[0]!=null;},"Pausa de recuperação não chegou");
                processos.set(3,iniciar("EXECUTION",null,System.getProperty("dgcar.execution.jar"),rabbitUri,mongoUri,porta,portaExecution,portaCustomer,chavePublica));aguardar(120,()->httpExecutionPronto(http,portaExecution,os2,tokenMecanico),"Execution não reiniciou");
                assertEquals(201,http.send(post("http://127.0.0.1:"+portaExecution+"/v1/execucoes/"+execAnterior2+"/conclusao",tokenMecanico,"{\"observacao\":\"Outra conclusão concorrente\",\"pecasUtilizadas\":[]}"),HttpResponse.BodyHandlers.ofString()).statusCode());
                aguardar(120,()->outraConclusao(dbOs,saga2,conclusao2),"Outra conclusão não foi recebida");canal.basicNack(pausaRecuperacao[0].getEnvelope().getDeliveryTag(),false,true);
                aguardar(120,()->preparacaoV2(dbOs,saga2,"DIVERGENTE","RECUSADA"),"Recusa da pausa não chegou à revisão");
                assertEquals("AGUARDANDO_CONCILIACAO",statusOs(dbOs,os2));assertEquals(0,quantidadeSaga(dbOs,"os_fechamentos_multiplos",saga2));assertEquals(0,quantidadeSaga(dbBilling,"billing_cobrancas_consolidadas",saga2));return;
            }
            if(testarInterrupcao){
                var novaPausa=new com.rabbitmq.client.GetResponse[1];aguardar(120,()->{novaPausa[0]=canal.basicGet("execution.pausa.comandos.v1",false);return novaPausa[0]!=null;},"Pausa de recuperação não chegou");UUID idPausa=UUID.fromString(json.readTree(novaPausa[0].getBody()).path("messageId").asText());
                Process osParado=processos.get(0);osParado.destroy();assertTrue(osParado.waitFor(30,TimeUnit.SECONDS));
                processos.set(3,iniciar("EXECUTION",null,System.getProperty("dgcar.execution.jar"),rabbitUri,mongoUri,porta,portaExecution,portaCustomer,chavePublica));aguardar(120,()->httpExecutionPronto(http,portaExecution,os2,tokenMecanico),"Execution não reiniciou");canal.basicNack(novaPausa[0].getEnvelope().getDeliveryTag(),false,true);
                aguardar(120,()->pausaPublicada(mongoUri,execAnterior2,idPausa),"Execution não publicou a confirmação de pausa");Process executionParado=processos.get(3);executionParado.destroy();assertTrue(executionParado.waitFor(30,TimeUnit.SECONDS));
                processos.set(0,iniciar("OS",os,System.getProperty("dgcar.os.jar"),rabbitUri,mongoUri,porta,portaExecution,portaCustomer,chavePublica));aguardar(120,()->httpPronto(http,porta),"OS não reiniciou");
                var comandoInterrupcao=new com.rabbitmq.client.GetResponse[1];aguardar(120,()->{comandoInterrupcao[0]=canal.basicGet("execution.interrupcao.comandos.v1",false);return comandoInterrupcao[0]!=null;},"Interrupção não chegou");
                processos.set(3,iniciar("EXECUTION",null,System.getProperty("dgcar.execution.jar"),rabbitUri,mongoUri,porta,portaExecution,portaCustomer,chavePublica));aguardar(120,()->httpExecutionPronto(http,portaExecution,os2,tokenMecanico),"Execution não reiniciou");
                var retomadaForaDoFluxo=json.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type","SolicitarRetomada").put("version",1).put("occurredAt",java.time.Instant.now().toString()).put("correlationId",UUID.randomUUID().toString()).put("sagaId",saga2.toString()).put("osId",os2.toString());retomadaForaDoFluxo.putObject("payload").put("executionOperationId",execAnterior2.toString()).put("pauseCommandId",idPausa.toString());canal.basicPublish("dgcar.comandos.v1","execution.pausa.retomar.v1",null,retomadaForaDoFluxo.toString().getBytes(StandardCharsets.UTF_8));
                aguardar(120,()->"ACEITA".equals(statusExecucao(mongoUri,execAnterior2)),"Retomada concorrente não foi aplicada");assertEquals(201,http.send(post("http://127.0.0.1:"+portaExecution+"/v1/execucoes/"+execAnterior2+"/conclusao",tokenMecanico,"{\"observacao\":\"Conclusão concorrente\",\"pecasUtilizadas\":[]}"),HttpResponse.BodyHandlers.ofString()).statusCode());
                aguardar(120,()->outraConclusao(dbOs,saga2,conclusao2),"Outra conclusão não foi recebida");canal.basicNack(comandoInterrupcao[0].getEnvelope().getDeliveryTag(),false,true);
                aguardar(120,()->preparacaoV2(dbOs,saga2,"DIVERGENTE","INTERRUPCAO_RECUSADA"),"Recusa da interrupção não chegou à revisão");assertEquals("AGUARDANDO_CONCILIACAO",statusOs(dbOs,os2));assertEquals(0,quantidadeSaga(dbOs,"os_fechamentos_multiplos",saga2));assertEquals(0,quantidadeSaga(dbBilling,"billing_cobrancas_consolidadas",saga2));return;
            }
            aguardar(120,()->"BAIXA_ESTOQUE".equals(etapaSaga(dbOs,saga2)),"Recuperação não aguardou Catalog indisponível");
            assertEquals(0,quantidadeSaga(dbBilling,"billing_cobrancas_consolidadas",saga2));assertEquals(0,contar(dbCatalog,"catalog_movimentos_reserva WHERE tipo='CONSUMO'"));
            var movimentoPendente=new com.rabbitmq.client.GetResponse[1];aguardar(120,()->{movimentoPendente[0]=canal.basicGet("catalog.movimentos.comandos.v2",false);return movimentoPendente[0]!=null;},"Comando de estoque não chegou");
            for(int i=0;i<2;i++)canal.basicPublish("dgcar.comandos.v1","catalog.reserva.usar.v2",movimentoPendente[0].getProps(),movimentoPendente[0].getBody());canal.basicAck(movimentoPendente[0].getEnvelope().getDeliveryTag(),false);
            processos.set(1,iniciar("CATALOG",catalog,System.getProperty("dgcar.catalog.jar"),rabbitUri,mongoUri,porta,portaExecution,portaCustomer,chavePublica));
            aguardar(120,()->"AGUARDANDO_PAGAMENTO".equals(statusOs(dbOs,os2)),"Recuperação v2 não chegou à cobrança");
            assertEquals(1,quantidadeSaga(dbBilling,"billing_cobrancas_consolidadas",saga2));assertEquals(1,contar(dbCatalog,"catalog_movimentos_reserva WHERE tipo='CONSUMO'"));
            try(var c=dbOs.getConnection();var q=c.prepareStatement("SELECT r.estado,p.estado,(SELECT count(*) FROM os_fechamento_reservas f WHERE f.saga_id=r.saga_id AND f.etapa='LIBERADA') FROM os_preparacoes_recuperacao_v2 r JOIN os_preparacao_pausas_v2 p ON p.preparacao_id=r.operacao_id WHERE r.saga_id=?")){q.setObject(1,saga2);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("APLICADA",r.getString(1));assertEquals("INTERROMPIDA",r.getString(2));assertEquals(2,r.getInt(3));}}
            // A terceira OS reproduz uma conclusão que vence a pausa, sem alterar bancos dos serviços.
            var terceira=http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/v1/ordens")).header("Authorization",token).header("Content-Type","application/json").header("Idempotency-Key",UUID.randomUUID().toString()).POST(HttpRequest.BodyPublishers.ofString("{\"clienteId\":1,\"veiculoId\":1}")).build(),HttpResponse.BodyHandlers.ofString());assertEquals(201,terceira.statusCode());var dados3=json.readTree(terceira.body());UUID os3=UUID.fromString(dados3.path("osId").asText()),saga3=UUID.fromString(dados3.path("sagaId").asText());
            var iniciarTerceira=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/v1/ordens/"+os3+"/iniciar-diagnostico")).header("Authorization",tokenMecanico).header("Idempotency-Key",UUID.randomUUID().toString()).method("PATCH",HttpRequest.BodyPublishers.noBody()).build();assertEquals(202,http.send(iniciarTerceira,HttpResponse.BodyHandlers.ofString()).statusCode());
            String caminho3="http://127.0.0.1:"+portaExecution+"/v1/ordens/"+os3+"/diagnosticos";aguardar(120,()->temPendente(http,caminho3,tokenMecanico),"Diagnóstico inicial da terceira OS ausente");
            var pendente3=http.send(HttpRequest.newBuilder(URI.create(caminho3)).header("Authorization",tokenMecanico).GET().build(),HttpResponse.BodyHandlers.ofString());UUID op3=UUID.fromString(json.readTree(pendente3.body()).path("pendentes").get(0).path("operacaoId").asText());
            assertEquals(201,http.send(post("http://127.0.0.1:"+portaExecution+"/v1/diagnosticos/"+op3+"/resultado",tokenMecanico,"{\"observacao\":\"Diagnóstico inicial\",\"itens\":[{\"tipo\":\"PECA\",\"referenciaId\":1,\"quantidade\":1}]}"),HttpResponse.BodyHandlers.ofString()).statusCode());
            aguardar(120,()->idOrcamento(dbBilling,os3)>0,"Orçamento inicial da terceira OS ausente");long inicial3=idOrcamento(dbBilling,os3);aguardar(120,()->vinculado(dbOs,saga3,inicial3),"Orçamento da terceira OS não vinculado");assertEquals(201,http.send(post("http://127.0.0.1:"+portaBilling+"/v1/orcamentos/"+inicial3+"/decisao",tokenCliente,"{\"decisao\":\"APROVADO\",\"versao\":1}"),HttpResponse.BodyHandlers.ofString()).statusCode());aguardar(120,()->reservaEncaminhada(dbOs,dbCatalog,saga3,1),"Execução da terceira OS ausente");UUID exec3=operacaoExecucao(dbOs,saga3);
            Process executionAnterior=processos.get(3);executionAnterior.destroy();assertTrue(executionAnterior.waitFor(30,TimeUnit.SECONDS),"Execution não encerrou");
            assertEquals(202,http.send(post("http://127.0.0.1:"+porta+"/v1/ordens/"+os3+"/diagnostico-complementar",token,"{\"motivo\":\"Revisão necessária\"}"),HttpResponse.BodyHandlers.ofString()).statusCode());
            var pausaPendente=new com.rabbitmq.client.GetResponse[1];aguardar(120,()->{pausaPendente[0]=canal.basicGet("execution.pausa.comandos.v1",false);return pausaPendente[0]!=null;},"Comando de pausa não chegou");
            assertEquals(exec3.toString(),json.readTree(pausaPendente[0].getBody()).path("payload").path("executionOperationId").asText());
            processos.set(3,iniciar("EXECUTION",null,System.getProperty("dgcar.execution.jar"),rabbitUri,mongoUri,porta,portaExecution,portaCustomer,chavePublica));
            aguardar(120,()->httpExecutionPronto(http,portaExecution,os3,tokenMecanico),"Execution não reiniciou");
            var concluir3=post("http://127.0.0.1:"+portaExecution+"/v1/execucoes/"+exec3+"/conclusao",tokenMecanico,"{\"observacao\":\"Execução concluída\",\"pecasUtilizadas\":[{\"pecaId\":1,\"quantidade\":1}]}");assertEquals(201,http.send(concluir3,HttpResponse.BodyHandlers.ofString()).statusCode());
            aguardar(120,()->conclusaoPendente(dbOs,saga3)!=null,"Conclusão concorrente não foi preservada");UUID conclusao3=conclusaoPendente(dbOs,saga3);
            canal.basicNack(pausaPendente[0].getEnvelope().getDeliveryTag(),false,true);
            aguardar(120,()->"REVISAO_PAUSA_COMPLEMENTO".equals(etapaSaga(dbOs,saga3)),"Recusa da pausa não chegou");
            String recuperacao="http://127.0.0.1:"+porta+"/v1/ordens/"+os3+"/diagnostico-complementar/recuperar-conclusao";var recuperar=post(recuperacao,token,"{\"conclusaoId\":\""+conclusao3+"\",\"motivo\":\"Conclusão conferida\"}");assertEquals(202,http.send(recuperar,HttpResponse.BodyHandlers.ofString()).statusCode());assertEquals(200,http.send(recuperar,HttpResponse.BodyHandlers.ofString()).statusCode());
            aguardar(120,()->"AGUARDANDO_PAGAMENTO".equals(statusOs(dbOs,os3)),"Recuperação não chegou à cobrança");
            assertEquals(2,contar(dbCatalog,"catalog_movimentos_reserva WHERE tipo='CONSUMO'"));assertEquals(2,contar(dbOs,"os_recuperacoes_conclusao_pausa"));
            try(var c=dbBilling.getConnection();var q=c.prepareStatement("SELECT count(*) FROM billing_cobrancas WHERE orcamento_id=? AND status='APURADA'")){q.setLong(1,inicial3);try(var r=q.executeQuery()){r.next();assertEquals(1,r.getInt(1));}}
            for(var processo:processos)assertTrue(processo.isAlive(),"Processo encerrou durante o teste");
        }finally{System.clearProperty("dgcar.test.catalog.port");for(var p:processos)p.destroy();for(var p:processos)if(!p.waitFor(10,TimeUnit.SECONDS)){p.destroyForcibly();p.waitFor();}}
    }
    private static boolean duasReservasEmExecucao(PGSimpleDataSource db,UUID saga)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT s.etapa='EXECUCAO' AND o.status='EM_EXECUCAO' AND (SELECT count(*) FROM os_reservas_confirmadas WHERE saga_id=s.id)=2 FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){return r.next()&&r.getBoolean(1);}}}
    private static boolean reservasEmExecucao(PGSimpleDataSource db,UUID saga,int qtd)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT s.etapa='EXECUCAO' AND o.status='EM_EXECUCAO' AND (SELECT count(*) FROM os_reservas_confirmadas WHERE saga_id=s.id)=? AND (SELECT count(*) FROM os_outbox WHERE saga_id=s.id AND tipo='SolicitarExecucao')=? FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=?")){q.setInt(1,qtd);q.setInt(2,qtd);q.setObject(3,saga);try(var r=q.executeQuery()){return r.next()&&r.getBoolean(1);}}}
    private static long quantidadePausas(PGSimpleDataSource db,UUID saga,String estado)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*) FROM os_sagas s JOIN os_diagnosticos_complementares d ON d.comando_id=s.solicitacao_diagnostico_id JOIN os_complemento_pausas p ON p.complemento_id=d.operacao_id WHERE s.id=? AND p.estado=?")){q.setObject(1,saga);q.setString(2,estado);try(var r=q.executeQuery()){r.next();return r.getLong(1);}}}
    private static boolean estadoPreparacao(PGSimpleDataSource db,UUID saga,UUID execucao,String estado)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_preparacoes_recuperacao_v2 r JOIN os_preparacao_pausas_v2 p ON p.preparacao_id=r.operacao_id WHERE r.saga_id=? AND p.execucao_id=? AND p.estado=?)")){q.setObject(1,saga);q.setObject(2,execucao);q.setString(3,estado);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}
    private static boolean estadoPausa(PGSimpleDataSource db,UUID saga,UUID execucao,String estado)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_sagas s JOIN os_diagnosticos_complementares d ON d.comando_id=s.solicitacao_diagnostico_id JOIN os_complemento_pausas p ON p.complemento_id=d.operacao_id WHERE s.id=? AND p.execucao_id=? AND p.estado=?)")){q.setObject(1,saga);q.setObject(2,execucao);q.setString(3,estado);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}
    private static boolean outraConclusao(PGSimpleDataSource db,UUID saga,UUID original)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_inbox_fechamento WHERE conteudo->>'type'='ExecucaoConcluida' AND conteudo->>'sagaId'=? AND mensagem_id<>?)")){q.setString(1,saga.toString());q.setObject(2,original);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}
    private static boolean preparacaoV2(PGSimpleDataSource db,UUID saga,String estado,String estadoExecucao)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_preparacoes_recuperacao_v2 r JOIN os_preparacao_pausas_v2 p ON p.preparacao_id=r.operacao_id WHERE r.saga_id=? AND r.estado=? AND p.estado=?)")){q.setObject(1,saga);q.setString(2,estado);q.setString(3,estadoExecucao);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}
    private static int quantidadeSaga(PGSimpleDataSource db,String tabela,UUID saga)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*) FROM "+tabela+" WHERE saga_id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){r.next();return r.getInt(1);}}}
    private static String statusExecucao(String uri,UUID execucao){try(var cliente=com.mongodb.client.MongoClients.create(uri)){var doc=cliente.getDatabase("execution_integracao").getCollection("execucoes").find(new org.bson.Document("_id",execucao.toString())).first();return doc==null?null:doc.getString("status");}}
    private static boolean pausaPublicada(String uri,UUID execucao,UUID pausa){try(var cliente=com.mongodb.client.MongoClients.create(uri)){var doc=cliente.getDatabase("execution_integracao").getCollection("execucoes").find(new org.bson.Document("_id",execucao.toString())).first();if(doc==null||!"PAUSADA".equals(doc.getString("status")))return false;var registros=doc.getList("coordenacoes",org.bson.Document.class);if(registros==null)return false;return registros.stream().anyMatch(r->pausa.toString().equals(r.getString("comandoId"))&&Boolean.TRUE.equals(r.get("evento",org.bson.Document.class).getBoolean("publicado")));}}
    private static UUID conclusaoPendente(PGSimpleDataSource db,UUID saga)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT mensagem_id FROM os_inbox_fechamento WHERE conteudo->>'type'='ExecucaoConcluida' AND conteudo->>'sagaId'=? AND resultado='RECONCILIAR'")){q.setString(1,saga.toString());try(var r=q.executeQuery()){return r.next()?r.getObject(1,UUID.class):null;}}}
    private static String etapaSaga(PGSimpleDataSource db,UUID saga)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT etapa FROM os_sagas WHERE id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){return r.next()?r.getString(1):"";}}}
    private static boolean httpExecutionPronto(HttpClient http,int porta,UUID os,String token){try{return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/v1/ordens/"+os+"/diagnosticos")).header("Authorization",token).timeout(java.time.Duration.ofSeconds(2)).GET().build(),HttpResponse.BodyHandlers.discarding()).statusCode()==200;}catch(Exception e){return false;}}
    private static long ultimoOrcamento(PGSimpleDataSource db,UUID os)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT COALESCE(max(id),0) FROM billing_orcamentos WHERE os_id=?")){q.setObject(1,os);try(var r=q.executeQuery()){r.next();return r.getLong(1);}}}
    private static String estadoCancelamento(PGSimpleDataSource db,UUID os)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT estado FROM os_cancelamentos WHERE os_id=?")){q.setObject(1,os);try(var r=q.executeQuery()){return r.next()?r.getString(1):null;}}}
    private static UUID reservaConfirmada(PGSimpleDataSource db,UUID saga)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT reserva_id FROM os_reservas_confirmadas WHERE saga_id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());return r.getObject(1,UUID.class);}}}
    private static HttpRequest post(String uri,String token,String body){return HttpRequest.newBuilder(URI.create(uri)).header("Authorization",token).header("Content-Type","application/json").header("Idempotency-Key",UUID.randomUUID().toString()).POST(HttpRequest.BodyPublishers.ofString(body)).build();}
    private static void alterarReservaTeste(PGSimpleDataSource db,UUID reserva,int quantidade)throws Exception{try(var c=db.getConnection()){c.setAutoCommit(false);try(var q=c.prepareStatement("UPDATE catalog_tentativa_itens SET quantidade=? WHERE operacao_id=(SELECT operacao_id FROM catalog_tentativas_reserva WHERE reserva_id=?) AND peca_id=1")){q.setInt(1,quantidade);q.setObject(2,reserva);assertEquals(1,q.executeUpdate());}try(var q=c.prepareStatement("UPDATE catalog_pecas SET quantidade_reservada=? WHERE id=1")){q.setInt(1,quantidade);assertEquals(1,q.executeUpdate());}c.commit();}}
    private static UUID operacaoExecucao(PGSimpleDataSource db,UUID saga)throws Exception{
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT solicitacao_execucao FROM os_sagas WHERE id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());return r.getObject(1,UUID.class);}}
    }
    private static boolean cobrancaPreparada(PGSimpleDataSource osDb,PGSimpleDataSource catalogDb,PGSimpleDataSource billingDb,UUID saga,long orcamento)throws Exception{
        try(var c=osDb.getConnection();var q=c.prepareStatement("SELECT s.etapa,o.status FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){if(!r.next()||!"PAGAMENTO".equals(r.getString(1))||!"AGUARDANDO_PAGAMENTO".equals(r.getString(2)))return false;}}
        try(var c=catalogDb.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT quantidade_estoque,quantidade_reservada FROM catalog_pecas WHERE id=1")){if(!r.next()||r.getInt(1)!=9||r.getInt(2)!=0)return false;}
        try(var c=billingDb.getConnection();var q=c.prepareStatement("SELECT status,valor FROM billing_cobrancas WHERE orcamento_id=?")){q.setLong(1,orcamento);try(var r=q.executeQuery()){return r.next()&&"APURADA".equals(r.getString(1))&&new BigDecimal("90.30").compareTo(r.getBigDecimal(2))==0;}}
    }
    private static HttpRequest solicitarPagamento(int porta,UUID os,String token,UUID operacao,String resultado){
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/v1/ordens/"+os+"/pagamentos")).header("Authorization",token).header("Content-Type","application/json").header("Idempotency-Key",operacao.toString()).POST(HttpRequest.BodyPublishers.ofString("{\"resultadoSimulado\":\""+resultado+"\"}")).build();
    }
    private static String statusPagamento(PGSimpleDataSource db,UUID op)throws Exception{
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT status FROM os_tentativas_pagamento WHERE operacao_id=?")){q.setObject(1,op);try(var r=q.executeQuery()){return r.next()?r.getString(1):null;}}
    }
    private static String statusOs(PGSimpleDataSource db,UUID osId)throws Exception{
        try(var c=db.getConnection();var q=c.prepareStatement("SELECT status FROM os_ordens WHERE id=?")){q.setObject(1,osId);try(var r=q.executeQuery()){return r.next()?r.getString(1):null;}}
    }
    private static Process iniciarEmulador(Path temporario,int portaPagamento,int portaEmulador)throws Exception{
        Path script=Path.of(System.getProperty("dgcar.emulator.script","../dgcar-fase4-payment-emulator/emulator.py")).toAbsolutePath().normalize();assertTrue(java.nio.file.Files.isRegularFile(script),"Emulador ausente: "+script);
        String python=System.getenv().getOrDefault("PAYMENT_PYTHON",System.getProperty("os.name").toLowerCase().contains("win")?"python":"python3");
        var pb=new ProcessBuilder(python,"-u",script.toString()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);
        pb.environment().put("PAYMENT_API_TOKEN","p".repeat(32));pb.environment().put("PAYMENT_WEBHOOK_SECRET","s".repeat(32));pb.environment().put("PAYMENT_WEBHOOK_URL","http://127.0.0.1:"+portaPagamento+"/interno/v1/webhooks/pagamentos");pb.environment().put("PAYMENT_PORT",Integer.toString(portaEmulador));pb.environment().put("PAYMENT_BIND","127.0.0.1");pb.environment().put("PAYMENT_DB",temporario.resolve("payments.sqlite3").toString());return pb.start();
    }
    private static Process iniciarBilling(String caminho,String rabbitUri,int portaOs,int portaBilling,Path chavePublica,int portaPagamento,int portaEmulador)throws Exception{
        assertNotNull(caminho);var jar=Path.of(caminho).toAbsolutePath();assertTrue(java.nio.file.Files.isRegularFile(jar));
        String java=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();
        var pb=new ProcessBuilder(java,"-jar",jar.toString()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);
        pb.environment().put("BILLING_JDBC_URL",billing.getJdbcUrl());pb.environment().put("BILLING_DB_USER",billing.getUsername());pb.environment().put("BILLING_DB_PASSWORD",billing.getPassword());pb.environment().put("BILLING_RABBIT_URI",rabbitUri);
        pb.environment().put("BILLING_IDLE_MS","100");pb.environment().put("BILLING_RETRY_MS","100");pb.environment().put("BILLING_HTTP_LOCAL","true");pb.environment().put("BILLING_HTTP_PORT",Integer.toString(portaBilling));pb.environment().put("BILLING_OS_HTTP_PORT",Integer.toString(portaOs));
        pb.environment().put("BILLING_PUBLIC_KEY_FILE",chavePublica.toString());pb.environment().put("BILLING_TOKEN_ISSUER","identity-local");pb.environment().put("BILLING_TOKEN_AUDIENCE","dgcar-local");pb.environment().put("BILLING_TOKEN_KEY_ID","teste");
        pb.environment().put("BILLING_PAGAMENTOS_SIMULADOS_LOCAL","true");pb.environment().put("BILLING_PAGAMENTOS_HTTP_PORT",Integer.toString(portaPagamento));pb.environment().put("BILLING_PAGAMENTOS_TOKEN","t".repeat(32));pb.environment().put("BILLING_WEBHOOK_SECRET","s".repeat(32));pb.environment().put("BILLING_EMULATOR_URL","http://127.0.0.1:"+portaEmulador+"/v1/payments");pb.environment().put("BILLING_EMULATOR_TOKEN","p".repeat(32));return pb.start();
    }
    private static void provisionarClientes(String caminho,PGSimpleDataSource db)throws Exception{
        try(var loader=new java.net.URLClassLoader(new java.net.URL[]{Path.of(caminho).toAbsolutePath().toUri().toURL()},FluxoDiagnosticoOrcamentoTest.class.getClassLoader())){
            var tipo=loader.loadClass("br.com.dgcar.customer.CustomerRepository");var repo=tipo.getConstructor(javax.sql.DataSource.class).newInstance(db);
            var cadastrar=tipo.getMethod("cadastrar",String.class,String.class,UUID.class);long cliente=(long)cadastrar.invoke(repo,"Cliente teste","cliente@example.test",UUID.randomUUID());long outro=(long)cadastrar.invoke(repo,"Outro cliente","outro@example.test",UUID.randomUUID());
            assertEquals(1,cliente);assertEquals(2,outro);assertEquals(1L,tipo.getMethod("cadastrarVeiculo",long.class,String.class).invoke(repo,cliente,"ABC1234"));
        }
    }
    private static boolean clientesAtivos(PGSimpleDataSource db)throws Exception{
        try(var c=db.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT count(*) FROM identity_clientes_projecao WHERE cliente_id IN (1,2) AND status='ATIVO'")){r.next();return r.getInt(1)==2;}
    }
    private static boolean reservaEncaminhada(PGSimpleDataSource osDb,PGSimpleDataSource catalogDb,UUID saga)throws Exception{
        return reservaEncaminhada(osDb,catalogDb,saga,2);
    }
    private static boolean reservaEncaminhada(PGSimpleDataSource osDb,PGSimpleDataSource catalogDb,UUID saga,int quantidadeReservada)throws Exception{
        try(var c=osDb.getConnection();var q=c.prepareStatement("SELECT s.etapa='EXECUCAO' AND o.status='EM_EXECUCAO' AND EXISTS(SELECT 1 FROM os_outbox WHERE saga_id=? AND tipo='SolicitarExecucao') AND EXISTS(SELECT 1 FROM os_inbox_aceite_execucao WHERE resultado='APLICADA' AND conteudo->>'sagaId'=s.id::text) FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=?")){
            q.setObject(1,saga);q.setObject(2,saga);try(var r=q.executeQuery()){if(!r.next()||!r.getBoolean(1))return false;}
        }
        try(var c=catalogDb.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT quantidade_reservada FROM catalog_pecas WHERE id=1")){return r.next()&&r.getInt(1)==quantidadeReservada;}
    }
    private static Process iniciarIdentity(String caminho,int porta,Path chavePrivada,String rabbitUri)throws Exception{
        assertNotNull(caminho,"Informe o JAR de IDENTITY");var jar=Path.of(caminho).toAbsolutePath();assertTrue(java.nio.file.Files.isRegularFile(jar));
        String java=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();
        var pb=new ProcessBuilder(java,"-jar",jar.toString()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);
        pb.environment().put("IDENTITY_JDBC_URL",identity.getJdbcUrl());pb.environment().put("IDENTITY_DB_USER",identity.getUsername());pb.environment().put("IDENTITY_DB_PASSWORD",identity.getPassword());pb.environment().put("IDENTITY_RABBIT_URI",rabbitUri);
        pb.environment().put("IDENTITY_HTTP_LOCAL","true");pb.environment().put("IDENTITY_HTTP_PORT",Integer.toString(porta));pb.environment().put("IDENTITY_PRIVATE_KEY_FILE",chavePrivada.toString());pb.environment().put("IDENTITY_ISSUER","identity-local");pb.environment().put("IDENTITY_AUDIENCE","dgcar-local");pb.environment().put("IDENTITY_KEY_ID","teste");return pb.start();
    }
    private static void provisionarIdentidades(String caminho,PGSimpleDataSource db)throws Exception{
        // Chama a operação interna real do Identity apenas no ambiente isolado de teste.
        try(var loader=new java.net.URLClassLoader(new java.net.URL[]{Path.of(caminho).toAbsolutePath().toUri().toURL()},FluxoDiagnosticoOrcamentoTest.class.getClassLoader())){
            var hash=loader.loadClass("br.com.dgcar.identity.security.HashSenha");var repo=loader.loadClass("br.com.dgcar.identity.adapter.IdentidadeRepository");var perfil=loader.loadClass("br.com.dgcar.identity.domain.Perfil");
            var instancia=repo.getConstructor(javax.sql.DataSource.class,hash).newInstance(db,hash.getConstructor().newInstance());var criar=repo.getMethod("criar",String.class,char[].class,perfil,Long.class);
            @SuppressWarnings({"rawtypes","unchecked"}) var atendente=Enum.valueOf((Class)perfil,"ATENDENTE");
            @SuppressWarnings({"rawtypes","unchecked"}) var mecanico=Enum.valueOf((Class)perfil,"MECANICO");
            @SuppressWarnings({"rawtypes","unchecked"}) var cliente=Enum.valueOf((Class)perfil,"CLIENTE");
            criar.invoke(instancia,"atendente","senha-atendente-teste".toCharArray(),atendente,null);criar.invoke(instancia,"mecanico","senha-mecanico-teste".toCharArray(),mecanico,null);
            criar.invoke(instancia,"cliente","senha-cliente-teste".toCharArray(),cliente,1L);criar.invoke(instancia,"outro","senha-outro-teste".toCharArray(),cliente,2L);
        }
    }
    private static HttpResponse<String> login(HttpClient http,int porta,String usuario,String senha)throws Exception{
        var body=new ObjectMapper().createObjectNode().put("login",usuario).put("senha",senha).toString();var q=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/v1/sessoes")).timeout(java.time.Duration.ofSeconds(5)).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build();return http.send(q,HttpResponse.BodyHandlers.ofString());
    }
    private static boolean identityPronto(HttpClient http,int porta)throws Exception{
        try{var q=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/v1/sessoes")).timeout(java.time.Duration.ofSeconds(2)).GET().build();return http.send(q,HttpResponse.BodyHandlers.discarding()).statusCode()==405;}
        catch(java.net.ConnectException|java.net.http.HttpTimeoutException e){return false;}
    }
    private static Process iniciar(String nome,PostgreSQLContainer<?> db,String caminho,String rabbitUri,String mongoUri,int porta,int portaExecution,int portaCustomer,Path chavePublica)throws Exception{
        assertNotNull(caminho,"Informe o JAR de "+nome);var jar=Path.of(caminho).toAbsolutePath();assertTrue(java.nio.file.Files.isRegularFile(jar),"JAR ausente: "+jar);
        String java=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();
        var pb=new ProcessBuilder(java,"-jar",jar.toString()).redirectErrorStream(true).redirectOutput(Path.of("target",nome.toLowerCase()+"-cancelamento-process.log").toFile());
        pb.environment().put(nome+"_RABBIT_URI",rabbitUri);
        if(db!=null){pb.environment().put(nome+"_JDBC_URL",db.getJdbcUrl());pb.environment().put(nome+"_DB_USER",db.getUsername());pb.environment().put(nome+"_DB_PASSWORD",db.getPassword());}
        else{pb.environment().put("EXECUTION_MONGO_URI",mongoUri);pb.environment().put("EXECUTION_MONGO_DATABASE","execution_integracao");}
        if(nome.equals("CATALOG")){pb.environment().put("CATALOG_OUTBOX_IDLE_MS","100");pb.environment().put("CATALOG_OUTBOX_RETRY_MS","100");pb.environment().put("CATALOG_HTTP_LOCAL","true");pb.environment().put("CATALOG_HTTP_PORT",System.getProperty("dgcar.test.catalog.port"));pb.environment().put("CATALOG_PUBLIC_KEY_FILE",chavePublica.toString());pb.environment().put("CATALOG_TOKEN_ISSUER","identity-local");pb.environment().put("CATALOG_TOKEN_AUDIENCE","dgcar-local");pb.environment().put("CATALOG_TOKEN_KEY_ID","teste");}
        else{pb.environment().put(nome+"_IDLE_MS","100");pb.environment().put(nome+"_RETRY_MS","100");}
        if(nome.equals("OS")){pb.environment().put("OS_HTTP_LOCAL","true");pb.environment().put("OS_HTTP_PORT",Integer.toString(porta));pb.environment().put("OS_CUSTOMER_HTTP_PORT",Integer.toString(portaCustomer));pb.environment().put("OS_CUSTOMER_ABERTURAS_TOKEN","token-local-os-customer-teste-123456");pb.environment().put("OS_CATALOG_HTTP_PORT",System.getProperty("dgcar.test.catalog.port"));}
        if(nome.equals("EXECUTION")){pb.environment().put("EXECUTION_HTTP_LOCAL","true");pb.environment().put("EXECUTION_HTTP_PORT",Integer.toString(portaExecution));pb.environment().put("EXECUTION_CONCLUSAO_V2_LOCAL","true");}
        if(nome.equals("CUSTOMER")){pb.environment().put("CUSTOMER_HTTP_LOCAL","true");pb.environment().put("CUSTOMER_HTTP_PORT",Integer.toString(portaCustomer));pb.environment().put("CUSTOMER_OS_ABERTURAS_TOKEN","token-local-os-customer-teste-123456");}
        if(nome.equals("OS")||nome.equals("CUSTOMER")||nome.equals("EXECUTION")){pb.environment().put(nome+"_PUBLIC_KEY_FILE",chavePublica.toString());pb.environment().put(nome+"_TOKEN_ISSUER","identity-local");pb.environment().put(nome+"_TOKEN_AUDIENCE","dgcar-local");pb.environment().put(nome+"_TOKEN_KEY_ID","teste");}
        return pb.start();
    }
    private static boolean temPendente(HttpClient client,String caminho,String token)throws Exception{
        try{var q=HttpRequest.newBuilder(URI.create(caminho)).header("Authorization",token).timeout(java.time.Duration.ofSeconds(2)).GET().build();var r=client.send(q,HttpResponse.BodyHandlers.ofString());return r.statusCode()==200&&new ObjectMapper().readTree(r.body()).path("pendentes").size()>0;}
        catch(java.net.ConnectException|java.net.http.HttpTimeoutException e){return false;}
    }
    private static boolean httpPronto(HttpClient client,int porta)throws Exception{
        try{var q=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/v1/ordens")).timeout(java.time.Duration.ofSeconds(2)).GET().build();client.send(q,HttpResponse.BodyHandlers.discarding());return true;}
        catch(java.io.IOException e){return false;}
    }
    private static boolean customerPronto(HttpClient client,int porta,String token)throws Exception{
        try{var q=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+porta+"/interno/v1/clientes/1/veiculos/1/elegibilidade")).header("Authorization",token).timeout(java.time.Duration.ofSeconds(2)).GET().build();var r=client.send(q,HttpResponse.BodyHandlers.ofString());return r.statusCode()==200&&new ObjectMapper().readTree(r.body()).path("elegivel").asBoolean();}
        catch(java.net.ConnectException|java.net.http.HttpTimeoutException e){return false;}
    }
    private static PGSimpleDataSource fonte(PostgreSQLContainer<?> p){var d=new PGSimpleDataSource();d.setURL(p.getJdbcUrl());d.setUser(p.getUsername());d.setPassword(p.getPassword());return d;}
    private static boolean tabela(PGSimpleDataSource d,String nome)throws Exception{try(var c=d.getConnection();var q=c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")){q.setString(1,nome);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}
    private static long idOrcamento(PGSimpleDataSource d,UUID osId)throws Exception{try(var c=d.getConnection();var q=c.prepareStatement("SELECT id FROM billing_orcamentos WHERE os_id=?")){q.setObject(1,osId);try(var r=q.executeQuery()){return r.next()?r.getLong(1):0;}}}
    private static boolean vinculado(PGSimpleDataSource d,UUID saga,long id)throws Exception{return vinculado(d,saga,id,1);}
    private static boolean vinculado(PGSimpleDataSource d,UUID saga,long id,int versao)throws Exception{try(var c=d.getConnection();var q=c.prepareStatement("SELECT orcamento_esperado_id=? AND orcamento_esperado_versao=? AND etapa='APROVACAO' FROM os_sagas WHERE id=?")){q.setLong(1,id);q.setInt(2,versao);q.setObject(3,saga);try(var r=q.executeQuery()){return r.next()&&r.getBoolean(1);}}}
    private static int contar(PGSimpleDataSource d,String tabela)throws Exception{try(var c=d.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT count(*) FROM "+tabela)){r.next();return r.getInt(1);}}
    private static String solicitacao(PGSimpleDataSource d,UUID saga)throws Exception{
        try(var c=d.getConnection();var q=c.prepareStatement("""
            SELECT jsonb_build_object('messageId',b.id,'type',b.tipo,'version',b.versao,'occurredAt',b.criado_em,'correlationId',b.correlation_id,
            'causationId',b.causation_id,'sagaId',b.saga_id,'osId',s.ordem_id,'payload',b.payload)::text
            FROM os_outbox b JOIN os_sagas s ON s.id=b.saga_id WHERE b.saga_id=? AND b.tipo='SolicitarOrcamento'
            """)){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());return r.getString(1);}}
    }
    private static String evento(PGSimpleDataSource d,long id)throws Exception{
        try(var c=d.getConnection();var q=c.prepareStatement("""
            SELECT jsonb_build_object('messageId',b.id,'type',b.tipo,'version',2,'occurredAt',b.criado_em,'correlationId',o.correlation_id,
            'causationId',b.causation_id,'sagaId',o.saga_id,'osId',o.os_id,'payload',jsonb_build_object('orcamentoId',o.id,'orcamentoVersao',o.versao,
            'itens',COALESCE((SELECT jsonb_agg(jsonb_build_object('pecaId',i.referencia_id,'quantidade',i.quantidade) ORDER BY i.referencia_id)
              FROM billing_orcamento_itens i WHERE i.orcamento_id=o.id AND i.tipo='PECA'),'[]'::jsonb)))::text
            FROM billing_outbox b JOIN billing_orcamentos o ON o.id=b.orcamento_id WHERE o.id=? AND b.tipo='OrcamentoGerado'
            """)){q.setLong(1,id);try(var r=q.executeQuery()){assertTrue(r.next());return r.getString(1);}}
    }
    @FunctionalInterface interface Condicao{boolean verificar()throws Exception;}
    private static void aguardar(int segundos,Condicao c,String mensagem)throws Exception{long fim=System.nanoTime()+TimeUnit.SECONDS.toNanos(segundos);while(System.nanoTime()<fim){if(c.verificar())return;Thread.sleep(100);}fail(mensagem);}
}
