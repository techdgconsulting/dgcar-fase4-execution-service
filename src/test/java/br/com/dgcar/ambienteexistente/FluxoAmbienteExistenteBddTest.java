package br.com.dgcar.ambienteexistente;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import static org.junit.jupiter.api.Assertions.assertEquals;

@EnabledIfSystemProperty(named="dgcar.bdd.ambiente",matches="true")
class FluxoAmbienteExistenteBddTest {
 @Test void executaCenario(){
  byte status=io.cucumber.core.cli.Main.run(new String[]{"--glue","br.com.dgcar.ambienteexistente","--plugin","pretty","--plugin","json:target/cucumber/ambiente-existente.json","classpath:features/ambiente_existente.feature"},Thread.currentThread().getContextClassLoader());
  assertEquals(0,status,"Cenário do ambiente existente falhou");
 }
}
