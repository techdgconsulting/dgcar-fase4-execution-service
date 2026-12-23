package br.com.dgcar.execution;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.execution.adapter.MongoDiagnosticoRepository;
import br.com.dgcar.execution.domain.ItemDiagnostico;
import com.mongodb.client.MongoClients;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
@EnabledIfSystemProperty(named="dgcar.os.jar",matches=".+")
class FluxoOsExecutionTest {
    @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final GenericContainer<?> mongo=new GenericContainer<>("mongo:7.0").withExposedPorts(27017).waitingFor(Wait.forListeningPort());
    @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
    @Test void solicitaDiagnosticoEEsperaPrecoDoCatalog()throws Exception{
        var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());
        String mongoUri="mongodb://"+mongo.getHost()+":"+mongo.getMappedPort(27017)+"/?directConnection=true";
        String rabbitUri="amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672);
        var processos=new java.util.ArrayList<Process>();
        try(var cliente=MongoClients.create(mongoUri)){
            processos.add(iniciar("OS",System.getProperty("dgcar.os.jar"),rabbitUri,mongoUri));
            processos.add(iniciar("EXECUTION",System.getProperty("dgcar.execution.jar"),rabbitUri,mongoUri));
            aguardar(90,()->pronto(db),"OS não aplicou as migrations");assertTrue(processos.get(0).isAlive(),"OS process stopped during startup");assertTrue(processos.get(1).isAlive(),"Execution process stopped during startup");
            UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),comando=UUID.randomUUID(),operacao=UUID.randomUUID();
            try(var c=db.getConnection()){c.setAutoCommit(false);
                try(var q=c.prepareStatement("INSERT INTO os_ordens(id,status,cliente_id,veiculo_id) VALUES (?,'EM_DIAGNOSTICO',1,1)")){q.setObject(1,os);q.executeUpdate();}
                try(var q=c.prepareStatement("INSERT INTO os_sagas(id,ordem_id,etapa,prazo_estoque,complemento,solicitacao_diagnostico_id) VALUES (?,?,'DIAGNOSTICO','PT168H',false,?)")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,comando);q.executeUpdate();}
                try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,versao) VALUES (?,?,'SolicitarDiagnostico',jsonb_build_object('operationId',?::text,'permiteSemItens',true),'dgcar.comandos.v1','execution.diagnostico.solicitar.v2','teste',2)")){q.setObject(1,comando);q.setObject(2,saga);q.setString(3,operacao.toString());q.executeUpdate();}
                c.commit();
            }
            var banco=cliente.getDatabase("execution_integracao");var repo=new MongoDiagnosticoRepository(banco);
            aguardar(90,()->banco.getCollection("diagnosticos").countDocuments(new org.bson.Document("_id",operacao.toString()))==1,"Execution não recebeu o comando");
            assertTrue(repo.registrar(operacao,UUID.randomUUID(),"Substituir filtro",List.of(new ItemDiagnostico(ItemDiagnostico.Tipo.PECA,1,2))));
            aguardar(90,()->estado(db,saga).equals("AGUARDANDO_PRECOS"),"OS não registrou o diagnóstico");
            try(var c=db.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT count(*) FROM os_outbox WHERE tipo='SolicitarOrcamento'")){assertTrue(r.next());assertEquals(0,r.getInt(1));}
            for(var p:processos)assertTrue(p.isAlive());
        }finally{for(var p:processos)p.destroy();for(var p:processos)if(!p.waitFor(10,TimeUnit.SECONDS)){p.destroyForcibly();p.waitFor();}}
    }
    private static Process iniciar(String tipo,String caminho,String rabbitUri,String mongoUri)throws Exception{
        assertNotNull(caminho);Path jar=Path.of(caminho).toAbsolutePath();assertTrue(java.nio.file.Files.isRegularFile(jar));
        String java=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();var pb=new ProcessBuilder(java,"-jar",jar.toString()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.to(Path.of("target",tipo.toLowerCase()+"-process.log").toFile()));
        pb.environment().put(tipo+"_RABBIT_URI",rabbitUri);pb.environment().put(tipo+"_IDLE_MS","100");pb.environment().put(tipo+"_RETRY_MS","100");
        if(tipo.equals("OS")){pb.environment().put("OS_JDBC_URL",postgres.getJdbcUrl());pb.environment().put("OS_DB_USER",postgres.getUsername());pb.environment().put("OS_DB_PASSWORD",postgres.getPassword());}
        else{pb.environment().put("EXECUTION_MONGO_URI",mongoUri);pb.environment().put("EXECUTION_MONGO_DATABASE","execution_integracao");}
        return pb.start();
    }
    private static boolean pronto(PGSimpleDataSource db)throws Exception{try(var c=db.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='os_tentativas_pagamento' AND column_name='metodo_pagamento')")){r.next();return r.getBoolean(1);}}
    private static String estado(PGSimpleDataSource db,UUID saga)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT resultado FROM os_diagnosticos_recebidos WHERE saga_id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){return r.next()?r.getString(1):"";}}}
    @FunctionalInterface interface Condicao{boolean verificar()throws Exception;}
    private static void aguardar(int segundos,Condicao condicao,String erro)throws Exception{long fim=System.nanoTime()+TimeUnit.SECONDS.toNanos(segundos);while(System.nanoTime()<fim){if(condicao.verificar())return;Thread.sleep(100);}fail(erro);}
}
