package br.com.dgcar.ambienteexistente;

import io.cucumber.java.After;
import io.cucumber.java.pt.Dado;
import io.cucumber.java.pt.E;
import io.cucumber.java.pt.Entao;
import io.cucumber.java.pt.Quando;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

public class PassosAmbienteExistente {
 private Process processo;
 private final BlockingQueue<String> saida=new LinkedBlockingQueue<>();
 private Thread leitor;
 @Dado("que o cliente, o veículo e o catálogo estão preparados no ambiente existente")
 public void preparar() throws Exception {
  var caminho=Path.of("src/test/ambiente-existente/fluxo.py").toAbsolutePath();
  var builder=new ProcessBuilder(System.getProperty("dgcar.bdd.python","python"),"-u",caminho.toString()).redirectErrorStream(true);
  for(String nome:new String[]{"DGCAR_KUBECONFIG","DGCAR_CONTEXT","DGCAR_NAMESPACE","DGCAR_TEST_PRIVATE_KEY"})
   if(builder.environment().getOrDefault(nome,"").isBlank())throw new IllegalStateException("Configuração obrigatória ausente: "+nome);
  processo=builder.start();
  leitor=new Thread(()->{try(var linhas=processo.inputReader(StandardCharsets.UTF_8)){String linha;while((linha=linhas.readLine())!=null)saida.offer(linha);}catch(Exception e){saida.offer("Erro ao ler processo: "+e.getClass().getSimpleName());}finally{saida.offer("BDD:fim");}},"bdd-ambiente-leitor");
  leitor.setDaemon(true);leitor.start();aguardar("ambiente");
 }
 @Quando("o atendente abre a OS no ambiente existente") public void abrir()throws Exception{aguardar("aberta");}
 @E("o diagnóstico é aprovado e as peças são reservadas integralmente") public void reservar()throws Exception{aguardar("execucao");}
 @E("o reparo é concluído e a cobrança é apurada") public void cobrar()throws Exception{aguardar("cobranca");}
 @Entao("o pagamento aprovado deixa a OS aguardando retirada") public void pagar()throws Exception{
  aguardar("pagamento");assertTrue(processo.waitFor(60,TimeUnit.SECONDS),"Processo do fluxo não terminou");assertEquals(0,processo.exitValue(),"Processo do fluxo falhou");
 }
 private void aguardar(String marco)throws Exception{
  long limite=System.nanoTime()+TimeUnit.MINUTES.toNanos(4);
  while(System.nanoTime()<limite){String linha=saida.poll(1,TimeUnit.SECONDS);if(linha==null)continue;if(linha.equals("BDD:"+marco))return;
   if(linha.equals("BDD:fim"))fail("Fluxo terminou antes do marco "+marco);if(!linha.startsWith("BDD:"))System.out.println(linha);
   else fail("Marco inesperado: "+linha+"; esperado "+marco);
  }fail("Tempo esgotado aguardando "+marco);
 }
 @After public void limpar()throws Exception{
  if(processo!=null&&processo.isAlive()){processo.destroy();if(!processo.waitFor(10,TimeUnit.SECONDS))processo.destroyForcibly();}
  if(leitor!=null)leitor.join(5000);
 }
}
