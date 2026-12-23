package br.com.dgcar.execution;

import io.cucumber.java.After;
import io.cucumber.java.pt.Dado;
import io.cucumber.java.pt.E;
import io.cucumber.java.pt.Entao;
import io.cucumber.java.pt.Quando;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import java.nio.file.Path;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectMethod;

/** Cada passo libera e verifica uma etapa do teste integrado real. */
public class PassosPagamentoOs {
 private FluxoBddCoordenacao coordenacao;private Thread executor;private String etapa;
 @Dado("que o cliente, o veículo e o catálogo estão disponíveis para a oficina")
 public void preparar()throws Exception{
  coordenacao=FluxoBddCoordenacao.instalar();var c=coordenacao;
  executor=new Thread(()->{
   try{
    var request=LauncherDiscoveryRequestBuilder.request().selectors(selectMethod(FluxoDiagnosticoOrcamentoTest.class,"diagnosticoAteOrcamentoComPrecosOriginaisEReentregas",Path.class)).build();
    var listener=new SummaryGeneratingListener();var launcher=LauncherFactory.create();launcher.registerTestExecutionListeners(listener);launcher.execute(request);
    var summary=listener.getSummary();if(summary.getTestsSucceededCount()!=1||summary.getTestsFailedCount()!=0||summary.getTestsAbortedCount()!=0||summary.getTestsSkippedCount()!=0){
     Throwable causa=summary.getFailures().isEmpty()?null:summary.getFailures().get(0).getException();throw new AssertionError("Teste integrado não concluiu com sucesso",causa);
    }
    c.concluido();
   }catch(Throwable e){c.falhar(e);}
  },"bdd-fluxo-os");executor.setDaemon(true);executor.start();coordenacao.aguardar("ambiente");etapa="ambiente";
 }
 @Quando("o atendente abre uma ordem de serviço") public void abrir()throws Exception{avancar("aberta");}
 @E("o diagnóstico é registrado e o cliente aprova o orçamento") public void aprovar()throws Exception{avancar("execucao");}
 @E("o mecânico conclui o reparo e a cobrança é apurada") public void concluir()throws Exception{avancar("cobranca");}
 @Quando("o pagamento simulado é recusado") public void recusar()throws Exception{avancar("recusa");}
 @Entao("a ordem continua aguardando pagamento") public void aguardandoPagamento(){assertEquals("recusa",etapa);}
 @Quando("o atendente solicita uma nova tentativa aprovada") public void pagar()throws Exception{avancar("aprovado");}
 @Entao("a ordem fica aguardando retirada") public void retirada()throws Exception{
  assertEquals("aprovado",etapa);coordenacao.avancar();executor.join(120000);assertFalse(executor.isAlive(),"Cenário integrado não encerrou");coordenacao.aguardar("concluido");
 }
 private void avancar(String proximo)throws Exception{coordenacao.avancar();coordenacao.aguardar(proximo);etapa=proximo;}
 @After public void limpar()throws InterruptedException{
  if(coordenacao!=null)coordenacao.liberar();if(executor!=null&&executor.isAlive()){executor.interrupt();executor.join(30000);}if(coordenacao!=null)FluxoBddCoordenacao.remover(coordenacao);if(executor!=null&&executor.isAlive())throw new IllegalStateException("Cenário não encerrou após interrupção");
 }
}
