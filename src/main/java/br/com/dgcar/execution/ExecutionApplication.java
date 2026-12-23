package br.com.dgcar.execution;

import br.com.dgcar.execution.adapter.*;
import br.com.dgcar.execution.security.AutorizadorLocal;
import com.mongodb.client.MongoClients;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.rabbitmq.client.ConnectionFactory;
import java.util.Map;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.bson.Document;

public final class ExecutionApplication {
    private ExecutionApplication() { }
    public static void main(String[] args){
        try {
            var env=System.getenv();var mongo=MongoClients.create(obrigatoria(env,"EXECUTION_MONGO_URI"));var banco=mongo.getDatabase(obrigatoria(env,"EXECUTION_MONGO_DATABASE"));
            banco.runCommand(new Document("ping",1));var repo=new MongoDiagnosticoRepository(banco);
            var rabbit=new ConnectionFactory();rabbit.setUri(obrigatoria(env,"EXECUTION_RABBIT_URI"));rabbit.setConnectionTimeout(5000);
            long vazio=numero(env,"EXECUTION_IDLE_MS",1000),inicial=numero(env,"EXECUTION_RETRY_MS",1000),max=numero(env,"EXECUTION_RETRY_MAX_MS",30000),timeout=numero(env,"EXECUTION_CONFIRM_MS",5000);
            var pub=new PublicadorDiagnosticoRabbit(repo,rabbit,timeout);var cons=new ConsumidorDiagnosticoRabbit(rabbit,repo,timeout);
            var repoExecucao=new MongoExecucaoRepository(banco);var pubExecucao=new PublicadorExecucaoRabbit(repoExecucao,rabbit,timeout);var consExecucao=new ConsumidorExecucaoRabbit(rabbit,repoExecucao,timeout);
            var pubConclusao=new PublicadorConclusaoRabbit(repoExecucao,rabbit,timeout);
            var pubInterrupcao=new PublicadorInterrupcaoRabbit(repoExecucao,rabbit,timeout);var consInterrupcao=new ConsumidorInterrupcaoRabbit(rabbit,repoExecucao,timeout);
            var repoPausa=new MongoPausaExecucaoRepository(banco);var pubPausa=new PublicadorPausaRabbit(repoPausa,rabbit,timeout);var consPausa=new ConsumidorPausaRabbit(rabbit,repoPausa,timeout);
            var p=new ProcessadorOutbox(pub::publicarUm,e->System.err.println("Falha na publicação: "+e.getClass().getSimpleName()),vazio,inicial,max);
            var q=new ProcessadorOutbox(cons::consumirUm,e->System.err.println("Falha no consumo: "+e.getClass().getSimpleName()),vazio,inicial,max);
            var pExecucao=new ProcessadorOutbox(pubExecucao::publicarUm,e->System.err.println("Falha no aceite de execução: "+e.getClass().getSimpleName()),vazio,inicial,max);
            var qExecucao=new ProcessadorOutbox(consExecucao::consumirUm,e->System.err.println("Falha no comando de execução: "+e.getClass().getSimpleName()),vazio,inicial,max);
            var pConclusao=new ProcessadorOutbox(pubConclusao::publicarUm,e->System.err.println("Falha na conclusão: "+e.getClass().getSimpleName()),vazio,inicial,max);
            var pInterrupcao=new ProcessadorOutbox(pubInterrupcao::publicarUm,e->System.err.println("Falha na publicação de interrupção: "+e.getClass().getSimpleName()),vazio,inicial,max);
            var qInterrupcao=new ProcessadorOutbox(consInterrupcao::consumirUm,e->System.err.println("Falha no comando de interrupção: "+e.getClass().getSimpleName()),vazio,inicial,max);
            var pPausa=new ProcessadorOutbox(pubPausa::publicarUm,e->System.err.println("Falha na publicação de pausa: "+e.getClass().getSimpleName()),vazio,inicial,max);
            var qPausa=new ProcessadorOutbox(consPausa::consumirUm,e->System.err.println("Falha no comando de pausa: "+e.getClass().getSimpleName()),vazio,inicial,max);
            try(var c=rabbit.newConnection();var canal=c.createChannel()){ConsumidorDiagnosticoRabbit.declarar(canal);ConsumidorExecucaoRabbit.declarar(canal);ConsumidorInterrupcaoRabbit.declarar(canal);ConsumidorPausaRabbit.declarar(canal);canal.exchangeDeclare(PublicadorDiagnosticoRabbit.EXCHANGE,"topic",true);}
            Thread publicador=new Thread(p,"execution-outbox"),consumidor=new Thread(q,"execution-diagnostico");publicador.start();consumidor.start();
            Thread publicadorExecucao=new Thread(pExecucao,"execution-aceite-outbox"),consumidorExecucao=new Thread(qExecucao,"execution-execucao");publicadorExecucao.start();consumidorExecucao.start();
            Thread publicadorConclusao=new Thread(pConclusao,"execution-conclusao-outbox");publicadorConclusao.start();
            Thread publicadorInterrupcao=new Thread(pInterrupcao,"execution-interrupcao-outbox"),consumidorInterrupcao=new Thread(qInterrupcao,"execution-interrupcao");publicadorInterrupcao.start();consumidorInterrupcao.start();
            Thread publicadorPausa=new Thread(pPausa,"execution-pausa-outbox"),consumidorPausa=new Thread(qPausa,"execution-pausa");publicadorPausa.start();consumidorPausa.start();
            ApiLocalExecution api=null; HealthServer health=null; MongoClient healthMongo=null;
            try {
                if("true".equalsIgnoreCase(env.get("EXECUTION_HTTP_LOCAL"))){
                    long porta=numero(env,"EXECUTION_HTTP_PORT",8081);if(porta>65535)throw new IllegalArgumentException("Porta inválida");
                    var autorizador=AutorizadorLocal.configurar(obrigatoria(env,"EXECUTION_PUBLIC_KEY_FILE"),obrigatoria(env,"EXECUTION_TOKEN_ISSUER"),obrigatoria(env,"EXECUTION_TOKEN_AUDIENCE"),obrigatoria(env,"EXECUTION_TOKEN_KEY_ID"));
                    boolean conclusaoV2="true".equalsIgnoreCase(env.get("EXECUTION_CONCLUSAO_V2_LOCAL"));
                    String bind=env.getOrDefault("EXECUTION_HTTP_BIND","127.0.0.1");api=ApiLocalExecution.iniciar(repo,repoExecucao,(int)porta,autorizador,conclusaoV2,bind,env.get("EXECUTION_OS_SERVICE_TOKEN"));System.out.println("API local Execution iniciada em "+bind+":"+api.porta());
                }
                if("true".equalsIgnoreCase(env.get("EXECUTION_HEALTH_ENABLED"))){
                    long porta=numero(env,"EXECUTION_HEALTH_PORT",8082);if(porta>65535)throw new IllegalArgumentException("Porta inválida");
                    var settings=MongoClientSettings.builder().applyConnectionString(new ConnectionString(obrigatoria(env,"EXECUTION_MONGO_URI")))
                        .applyToClusterSettings(builder->builder.serverSelectionTimeout(2,TimeUnit.SECONDS))
                        .applyToSocketSettings(builder->builder.connectTimeout(2,TimeUnit.SECONDS).readTimeout(2,TimeUnit.SECONDS)).build();
                    healthMongo=MongoClients.create(settings);
                    var rabbitHealth=new ConnectionFactory();rabbitHealth.setUri(obrigatoria(env,"EXECUTION_RABBIT_URI"));
                    rabbitHealth.setConnectionTimeout(2000);rabbitHealth.setHandshakeTimeout(2000);
                    var workers=List.of(publicador,consumidor,publicadorExecucao,consumidorExecucao,publicadorConclusao,publicadorInterrupcao,consumidorInterrupcao,publicadorPausa,consumidorPausa);
                    health=HealthServer.iniciar((int)porta,()->workers.stream().allMatch(Thread::isAlive),healthMongo.getDatabase(obrigatoria(env,"EXECUTION_MONGO_DATABASE")),rabbitHealth);
                }
            }catch(Exception e){if(health!=null)health.close();if(healthMongo!=null)healthMongo.close();publicador.interrupt();consumidor.interrupt();publicadorExecucao.interrupt();consumidorExecucao.interrupt();publicadorConclusao.interrupt();publicadorInterrupcao.interrupt();consumidorInterrupcao.interrupt();publicadorPausa.interrupt();consumidorPausa.interrupt();mongo.close();throw e;}
            ApiLocalExecution apiFinal=api;
            var healthFinal=health;var healthMongoFinal=healthMongo;
            Runtime.getRuntime().addShutdownHook(new Thread(()->{if(healthFinal!=null)healthFinal.close();if(healthMongoFinal!=null)healthMongoFinal.close();if(apiFinal!=null)apiFinal.close();publicador.interrupt();consumidor.interrupt();publicadorExecucao.interrupt();consumidorExecucao.interrupt();publicadorConclusao.interrupt();publicadorInterrupcao.interrupt();consumidorInterrupcao.interrupt();publicadorPausa.interrupt();consumidorPausa.interrupt();try{publicador.join(10000);consumidor.join(10000);publicadorExecucao.join(10000);consumidorExecucao.join(10000);publicadorConclusao.join(10000);publicadorInterrupcao.join(10000);consumidorInterrupcao.join(10000);publicadorPausa.join(10000);consumidorPausa.join(10000);}catch(InterruptedException e){Thread.currentThread().interrupt();}finally{mongo.close();}},"execution-shutdown"));
            System.out.println("Execution: processadores iniciados");
        }catch(Exception e){System.err.println("Falha ao iniciar Execution: "+e.getClass().getSimpleName());System.exit(1);}
    }
    private static String obrigatoria(Map<String,String> env,String nome){String v=env.get(nome);if(v==null||v.isBlank())throw new IllegalArgumentException("Configuração ausente: "+nome);return v;}
    private static long numero(Map<String,String> env,String nome,long padrao){String v=env.get(nome);if(v==null||v.isBlank())return padrao;long n=Long.parseLong(v);if(n<=0)throw new IllegalArgumentException("Configuração inválida: "+nome);return n;}
}
