# tpf-replica

Réplica voluntária do arquivo. Liga-se ao hub do líder, regista-se com um token de uso único, autentica-se com Ed25519 e guarda chunks cifrados.

Só usa o JDK (Java 17+): `java.net.http.WebSocket`, `KeyPairGenerator`/`Signature`/`KeyFactory` com `"Ed25519"`.

```
mvn package
java -jar target/tpf-replica-1.0-SNAPSHOT.jar <id> <url> <quotaBytes> [token]
```

O formato das mensagens, a sincronização e as experiências estão no README do `tpf-lider`.
