package br.com.dgcar.execution.security;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.util.Base64;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AutorizadorLocalConfigTest {

    @Test
    void carregaChavePublicaPemConfigurada(@TempDir Path temporario) throws Exception {
        var gerador = KeyPairGenerator.getInstance("RSA");
        gerador.initialize(2048);
        var chave = gerador.generateKeyPair().getPublic();
        var pem = "-----BEGIN PUBLIC KEY-----\n"
                + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(chave.getEncoded())
                + "\n-----END PUBLIC KEY-----\n";
        var arquivo = temporario.resolve("identity-public.pem");
        Files.writeString(arquivo, pem);

        assertNotNull(AutorizadorLocal.configurar(arquivo.toString(), "identity-local", "dgcar-local", "teste"));
    }

    @Test
    void rejeitaArquivoQueNaoContemChavePublicaPem(@TempDir Path temporario) throws Exception {
        var arquivo = temporario.resolve("private.pem");
        Files.writeString(arquivo, "-----BEGIN PRIVATE KEY-----\nnot-a-public-key\n-----END PRIVATE KEY-----\n");

        assertThrows(IllegalArgumentException.class,
                () -> AutorizadorLocal.configurar(arquivo.toString(), "identity-local", "dgcar-local", "teste"));
    }
}
