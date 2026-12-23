package br.com.dgcar.execution;

import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Sincroniza passos Gherkin e o cenário integrado sem alterar seu comportamento JUnit normal. */
final class FluxoBddCoordenacao {
 private static final AtomicReference<FluxoBddCoordenacao> ATUAL=new AtomicReference<>();
 private final BlockingQueue<String> marcos=new ArrayBlockingQueue<>(1);
 private final BlockingQueue<Boolean> permissoes=new ArrayBlockingQueue<>(1);
 private final AtomicReference<Throwable> falha=new AtomicReference<>();
 static FluxoBddCoordenacao instalar(){var c=new FluxoBddCoordenacao();if(!ATUAL.compareAndSet(null,c))throw new IllegalStateException("Cenário BDD já em execução");return c;}
 static void remover(FluxoBddCoordenacao c){ATUAL.compareAndSet(c,null);}
 static void marco(String nome)throws InterruptedException{
  var c=ATUAL.get();if(c==null)return;
  c.marcos.put(nome);if(c.permissoes.poll(180,TimeUnit.SECONDS)==null)throw new IllegalStateException("Passo BDD não avançou: "+nome);
 }
 void falhar(Throwable e){falha.compareAndSet(null,e);marcos.offer("FALHA");}
 void concluido(){if(!marcos.offer("concluido"))falhar(new IllegalStateException("Marco de conclusão não pôde ser registrado"));}
 void aguardar(String esperado)throws Exception{
  long prazo=System.nanoTime()+Duration.ofMinutes(5).toNanos();
  while(System.nanoTime()<prazo){Throwable e=falha.get();if(e!=null)throw new AssertionError("Cenário integrado falhou",e);String recebido=marcos.poll(1,TimeUnit.SECONDS);if(recebido!=null){if("FALHA".equals(recebido))throw new AssertionError("Cenário integrado falhou",falha.get());if(!esperado.equals(recebido))throw new AssertionError("Esperado "+esperado+", recebido "+recebido);return;}}
  throw new AssertionError("Tempo excedido aguardando "+esperado);
 }
 void avancar(){if(!permissoes.offer(Boolean.TRUE))throw new IllegalStateException("Cenário já liberado");}
 void liberar(){permissoes.offer(Boolean.TRUE);}
}
