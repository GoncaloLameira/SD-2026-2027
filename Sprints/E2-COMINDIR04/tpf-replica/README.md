# tpf-replica

Réplica voluntária do arquivo. Liga-se ao hub do líder, regista-se com um token de uso único, autentica-se com Ed25519 e guarda chunks cifrados. A partir do E2-04 também devolve chunks (`FETCH`), apaga-os (`DELETE`), guarda o manifesto cifrado de versão mais alta (`manifesto.bin`), envia o inventário e responde a desafios de posse (`POSSE?`). Nunca decifra nada.

Falhas injetadas (`-Dtpf.falha=...`): as do E2-03 e `ack-antes` (Falha 3 do E2-04: envia o `ACK` antes de gravar e termina).

Só usa o JDK (Java 17+): `java.net.http.WebSocket`, `KeyPairGenerator`/`Signature`/`KeyFactory` com `"Ed25519"`.

```
mvn package
java -jar target/tpf-replica-1.0-SNAPSHOT.jar <id> <url> <quotaBytes> [token]
```

O formato das mensagens, a sincronização e as experiências estão no README do `tpf-lider`.
