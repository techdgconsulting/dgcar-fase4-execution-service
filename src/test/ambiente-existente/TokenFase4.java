import java.nio.file.*;
import java.security.*;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Instant;
import java.util.*;
import java.nio.charset.StandardCharsets;

public class TokenFase4 {
 public static void main(String[] a) throws Exception {
  var key=KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(Path.of(a[0]))));
  long now=Instant.now().getEpochSecond();
  String issuer=System.getenv().getOrDefault("DGCAR_JWT_ISSUER","identity-local");
  String audience=System.getenv().getOrDefault("DGCAR_JWT_AUDIENCE","dgcar-local");
  String keyId=System.getenv().getOrDefault("DGCAR_JWT_KEY_ID","teste");
  String header="{\"alg\":\"RS256\",\"typ\":\"at+jwt\",\"kid\":\""+keyId+"\"}";
  String claim="{\"iss\":\""+issuer+"\",\"aud\":\""+audience+"\",\"sub\":\""+UUID.randomUUID()+"\",\"jti\":\""+UUID.randomUUID()+"\",\"iat\":"+now+",\"nbf\":"+now+",\"exp\":"+(now+300)+",\"perfil\":\""+a[1]+"\""+(a.length>2?",\"clienteId\":"+Long.parseLong(a[2]):"")+"}";
  var enc=Base64.getUrlEncoder().withoutPadding();
  String data=enc.encodeToString(header.getBytes(StandardCharsets.UTF_8))+"."+enc.encodeToString(claim.getBytes(StandardCharsets.UTF_8));
  var sig=Signature.getInstance("SHA256withRSA");sig.initSign(key);sig.update(data.getBytes(StandardCharsets.US_ASCII));
  System.out.print(data+"."+enc.encodeToString(sig.sign()));
 }
}
