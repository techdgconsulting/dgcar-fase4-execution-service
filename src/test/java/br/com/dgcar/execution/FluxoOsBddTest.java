package br.com.dgcar.execution;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** Runner explícito: a suíte comum não inicia os serviços distribuídos. */
@EnabledIfSystemProperty(named="dgcar.fluxo.completo",matches="true")
class FluxoOsBddTest {
 @Test void executaCenarioGherkin(){
  byte status=io.cucumber.core.cli.Main.run(new String[]{"--glue","br.com.dgcar.execution","--plugin","pretty","--plugin","json:target/cucumber/pagamento-os.json","classpath:features/pagamento_os.feature"},Thread.currentThread().getContextClassLoader());
  assertEquals(0,status,"Cenário BDD falhou");
 }
}
