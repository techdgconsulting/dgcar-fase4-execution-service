package br.com.dgcar.execution.adapter;
import br.com.dgcar.execution.security.AutorizadorLocal;
import com.nimbusds.jose.*;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jwt.*;
import java.security.*;
import java.security.interfaces.*;
import java.time.*;
import java.util.*;
final class CredenciaisTeste {
 final KeyPair par;
 CredenciaisTeste()throws Exception{var g=KeyPairGenerator.getInstance("RSA");g.initialize(2048);par=g.generateKeyPair();}
 AutorizadorLocal autorizador(){return new AutorizadorLocal((RSAPublicKey)par.getPublic(),"identity-local","dgcar-local","teste",Clock.systemUTC());}
 String token(String perfil,Instant agora)throws Exception{
  var b=new JWTClaimsSet.Builder().issuer("identity-local").audience("dgcar-local").subject(UUID.randomUUID().toString()).jwtID(UUID.randomUUID().toString()).issueTime(Date.from(agora)).notBeforeTime(Date.from(agora)).expirationTime(Date.from(agora.plusSeconds(300))).claim("perfil",perfil);
  if("CLIENTE".equals(perfil))b.claim("clienteId",1L);
  var jwt=new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).type(new JOSEObjectType("at+jwt")).keyID("teste").build(),b.build());jwt.sign(new RSASSASigner((RSAPrivateKey)par.getPrivate()));return "Bearer "+jwt.serialize();
 }
}
