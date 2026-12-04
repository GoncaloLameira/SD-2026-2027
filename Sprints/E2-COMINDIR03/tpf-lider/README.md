# tpf-lider

Aplicação líder do Trabalho Prático Final de Sistemas Distribuídos.

Este README cobre dois sprints:

- **E2-02 (caminho de escrita local):** cada registo é gravado em `registos.log` com `fsync` antes de o líder responder. Os registos são juntados em chunks, que são selados por tamanho ou por tempo, cifrados com AES-256-GCM (com uma chave derivada por HKDF) e guardados em `selados/` com o nome igual ao SHA-256 do conteúdo.
- **E2-03 (comunicação com as réplicas):** o líder passou a ter um hub pub/sub sobre WebSocket (`PubSubHub`), no mesmo processo do `LeaderBot`. As réplicas voluntárias (projeto `tpf-replica`) registam-se com um token de uso único e autenticam-se por desafio-resposta Ed25519. Cada chunk selado é colocado em R réplicas, e o catálogo regista onde ficaram as cópias.

## Configuração

Criar um ficheiro `.env` na raiz do projeto com:

```
DISCORD_TOKEN=<token_do_bot>
```

O ficheiro `.env` não deve ser adicionado ao repositório. O mesmo vale para `master.key`, `registos.log`, `replicas.txt`, `catalogo.txt`, `selados/` e `eventos-*.txt`, que são dados de execução.

### Parâmetros (`Wire`)

Todos os parâmetros podem ser alterados sem recompilar. A prioridade é esta: primeiro a propriedade de sistema (`-Dtpf.porto=9000`), depois um ficheiro `tpf.properties` na pasta de trabalho e, por fim, o valor por omissão.

| Constante | Propriedade | Omissão |
|---|---|---|
| porto do hub | `tpf.porto` | 8765 |
| `PERIODO_HB_MS` | `tpf.periodoHbMs` | 2000 |
| `SUSPEITA_MS` | `tpf.suspeitaMs` | 6000 (3 HB em falta) |
| `MORTA_MS` | `tpf.mortaMs` | 10000 (5 HB em falta) |
| `TOKEN_VALIDADE_MS` | `tpf.tokenValidadeMs` | 600000 (10 min) |
| `R` | `tpf.r` | 3 |
| `W_MIN` | `tpf.wMin` | 2 |
| `ACK_TIMEOUT_MS` | `tpf.ackTimeoutMs` | 4000 |
| `MAX_RONDAS` | `tpf.maxRondas` | 3 |
| `MARGEM_BYTES` | `tpf.margemBytes` | 65536 |
| `ALFA` | `tpf.alfa` | 1.0 |
| `BACKOFF_MIN_MS` / `BACKOFF_MAX_MS` | `tpf.backoffMinMs` / `tpf.backoffMaxMs` | 1000 / 30000 |
| `CHUNK_MAX_BYTES` | `tpf.chunkMaxBytes` | 65536 |
| `PAD_BYTES` | `tpf.padBytes` | 4096 |
| `SELAGEM_MS` | `tpf.selagemMs` | 5000 |

A maioria não é uma constante. `Wire.maioria()` calcula ⌊R/2⌋+1 e `Wire.acksNecessarios()` devolve `max(W_MIN, ⌊R/2⌋+1)`, que dá 2 com R = 3 e 3 com R = 5. As duas funções leem sempre o R atual, para continuarem certas quando o `/config r` for implementado.

## Execução

Executar a classe `tpf.LeaderBot` (por exemplo, a partir do IDE). O hub arranca antes do Discord, no porto 8765.

- **Testes do E2-02:** `mvn test` corre `ChunkCryptoTest` e `ChunkTest` (JUnit 5).
- **Verificação dos chunks:** `java tpf.VerificarSelados`, executado na pasta do líder, abre todos os chunks de `selados/` com a master key e compara os registos com os do `registos.log`.

**Modo consola (sem Discord).** `java tpf.LeaderBot --consola` arranca o hub e lê comandos do teclado: `token`, `estado`, `registar <texto>`, `rajada <n> <ms>`, `remover <id>` e `sair`. Este modo foi útil para correr as experiências sem depender do bot.

### Lançar N réplicas

No projeto `tpf-replica`:

```
mvn package
# 1.º registo de cada réplica: um token diferente por réplica (/replica-token)
java -jar target/tpf-replica-1.0-SNAPSHOT.jar r1 ws://localhost:8765 8MB <token1>
java -jar target/tpf-replica-1.0-SNAPSHOT.jar r2 ws://localhost:8765 8MB <token2>
java -jar target/tpf-replica-1.0-SNAPSHOT.jar r3 ws://localhost:8765 8MB <token3>
# Arranques seguintes: sem token
java -jar target/tpf-replica-1.0-SNAPSHOT.jar r1 ws://localhost:8765 8MB
```

O script `lancar-replicas.sh <N> <url> <quota> [tokens.txt]` lança `r1` a `rN` em segundo plano. Se receber um ficheiro de tokens, usa um token por linha. A quota aceita bytes ou os sufixos K, M e G. Cada réplica guarda os seus dados em `dados-<id>/` e os eventos em `eventos-<id>.txt`, ambos na pasta de onde foi lançada. Assim, várias réplicas podem partilhar a mesma pasta sem conflitos.

## Comandos Discord

| Comando | Quem | Efeito |
|---|---|---|
| `/registar <texto>` | todos | grava o registo em `registos.log` (com `fsync`) e responde com o LSN |
| mensagem em `#arquivo` | todos | mesmo caminho que `/registar`. Mensagens de bots ou de outros canais são ignoradas |
| `/rajada <n> <intervaloms>` | admin-arquivo | injeta n registos sintéticos (cerca de 256 bytes cada) pelo mesmo método, por ordem |
| `/estado` | todos | estado, ocupação (usados/quota) e número de chunks de cada réplica; totais de SELADO, DURAVEL e subreplicados |
| `/replica-token` | admin-arquivo | token de uso único, válido 10 min, com resposta efémera |
| `/replica-remover <id>` | admin-arquivo | revoga a chave (sai de `replicas.txt`), fecha a ligação e exclui a réplica da colocação |
| `/config`, `/recuperar` | | mantêm a resposta provisória do sprint anterior |

## Formato das mensagens

São todas mensagens de texto WebSocket, com os campos separados por `;`. Os campos binários vão em Base64.

### Registo e autenticação

| Sentido | Mensagem | Notas |
|---|---|---|
| réplica → hub | `OLA;<id>;<chavePublicaB64>;<token>` | 1.º registo. A chave pública vai em X.509 |
| réplica → hub | `OLA;<id>` | ligações seguintes |
| hub → réplica | `DESAFIO;<nonceB64>` | 32 bytes de `SecureRandom`, novos em cada ligação |
| réplica → hub | `PROVA;<id>;<assinaturaB64>` | Ed25519 sobre `"tpf-registo\|" + id + "\|" + nonceB64` (UTF-8) |
| réplica → hub | `SUB;<topico>` | só `tpf-r-<o seu id>` e `tpf-ctl` |
| réplica → hub | `PUB;<topico>;<mensagem>` | só `tpf-lider` |

O hub não envia nenhuma mensagem de "registo aceite". Se a PROVA falhar, fecha a ligação. A réplica considera o registo aceite quando a ligação se mantém aberta durante um período de heartbeat inteiro. Nessa altura grava `dados-<id>/registada` e, a partir daí, usa só `OLA;<id>`. Quando chega um `OLA` com token mas com um id e uma chave que já estão em `replicas.txt`, o hub trata-o como religação e não toca no token. Isto cobre o caso de uma réplica que caiu antes de gravar a marca.

### Tópicos

| Tópico | Quem publica | Quem subscreve | Uso |
|---|---|---|---|
| `tpf-r-<id>` | líder | só a réplica `<id>` | `STORE` |
| `tpf-ctl` | líder | todas as réplicas | difusão (próximo sprint) |
| `tpf-lider` | réplicas | líder, em processo | `HB`, `INVENTARIO`, `ACK` |

### Conteúdo (dentro de `PUB;tpf-lider;...` ou publicado em `tpf-r-<id>`)

| Mensagem | Sentido |
|---|---|
| `HB;<id>;<usados>;<quota>` | réplica → líder, a cada `PERIODO_HB_MS` |
| `INVENTARIO;<id>;<chunkId1>,<chunkId2>,...` | réplica → líder, depois de cada ligação |
| `STORE;<chunkId>;<hdrB64>;<binB64>` | líder → réplica, em `tpf-r-<id>` |
| `ACK;<id>;<chunkId>;<sha256>` | réplica → líder, só depois de gravar os ficheiros |

## Ficheiros

| Ficheiro | Onde | Conteúdo |
|---|---|---|
| `registos.log` | líder | `lsn;instante;autor;canal;textoB64`, uma linha por registo |
| `replicas.txt` | líder | `id;chavePublicaB64`, uma linha por réplica |
| `catalogo.txt` | líder | `chunkId;lsnDe;lsnAte;tamanho;replicas;estado` |
| `selados/<chunkId>.bin` / `.hdr` | líder | chunk cifrado e `keyVersion;saltB64;nonceB64` |
| `master.key` | líder | 32 bytes, com permissões só do dono; nunca sai do líder |
| `eventos-lider.txt` | líder | `instante;evento;detalhe`, com os eventos `REGISTO`, `SELADO`, `STORE`, `ACK`, `ACK-REJEITADO`, `DURAVEL`, `SUBREPLICADO`, `RONDA`, `ESTADO`, `ERRO`, ...) |
| `dados-<id>/chave.priv` / `chave.pub` | réplica | par Ed25519 em PKCS#8 e X.509, com permissões só do dono |
| `dados-<id>/<chunkId>.bin` / `.hdr` | réplica | só bytes cifrados e o cabeçalho |
| `eventos-<id>.txt` | réplica | `LIGADO`, `DESLIGADO`, `RELIGAR <ms>`, `STORE`, `QUOTA`, `ERRO` |

`replicas.txt`, `catalogo.txt` e os ficheiros dos chunks são sempre escritos da mesma forma: primeiro num ficheiro temporário na mesma pasta e depois com `Files.move(..., ATOMIC_MOVE, REPLACE_EXISTING)`. Quem lê vê a versão antiga ou a nova, nunca um ficheiro escrito a meio. O temporário tem de ficar na mesma pasta porque um `ATOMIC_MOVE` entre sistemas de ficheiros diferentes não é possível.

## Caminho de escrita local (E2-02)

### Registo durável

O `/registar`, as mensagens do `#arquivo` e o `/rajada` chamam todos o mesmo método, `Arquivo.registar(autor, canal, texto)`, que é `synchronized`. Os passos são estes:

1. atribui o próximo LSN (o primeiro é 1);
2. escreve a linha `lsn;instante;autor;canal;textoB64` no `registos.log`, que está aberto em modo `APPEND`;
3. chama `FileChannel.force(true)`, que é o `fsync`;
4. só depois devolve o LSN, e só então o comando responde;
5. regista o evento `REGISTO` e junta o registo ao chunk aberto.

O `instante` é medido em milissegundos desde 1970. O texto vai em Base64 porque pode ter `;` e quebras de linha. Do autor e do canal são retirados os `;` e as quebras de linha.

**Porquê o `force(true)`:** um `write` só garante que os dados estão na *cache* do sistema operativo. Se a máquina for abaixo, uma resposta já enviada podia referir um registo que não ficou em disco. Com o `force` antes da resposta, todo o LSN que o utilizador vê está no disco.

**No arranque**, o líder:

- lê o `registos.log` e continua a partir do último LSN, sem repetir nem saltar números;
- se a última linha estiver incompleta (o líder caiu a meio da escrita), corta o ficheiro no último `\n`. Esse registo nunca chegou a ser confirmado, porque a resposta só sai depois do `fsync`;
- volta a pôr no chunk aberto os registos com LSN maior do que o último já selado. Esse valor vem do catálogo e dos chunks em `selados/` que ainda não estão no catálogo (o líder consegue abri-los porque tem a master key). Assim, um `kill -9` entre o registo e a selagem não perde nada.

### Chunk aberto e selagem

O chunk aberto é selado em duas situações:

- **Por tamanho:** quando o tamanho serializado atinge `CHUNK_MAX_BYTES`. O registo que passa o limite fica no chunk e provoca a selagem imediata.
- **Por tempo:** `SELAGEM_MS` depois do primeiro registo do chunk, através de um `ScheduledExecutorService`. Cada chunk tem um número de geração. Um temporizador de um chunk que entretanto já foi selado por tamanho não faz nada.

Um chunk selado nunca muda: o registo seguinte abre um chunk novo.

**Formato binário do chunk** (antes de cifrar, *big-endian*):

| Campo | Tamanho |
|---|---|
| magic `"TPFC"` | 4 bytes |
| versão do formato (1) | 1 byte |
| n = número de registos | int32 |
| para cada registo: `lsn` | int64 |
| `instante` (ms) | int64 |
| `autor` | uint16 com o comprimento + bytes UTF-8 |
| `canal` | uint16 com o comprimento + bytes UTF-8 |
| `texto` | int32 com o comprimento + bytes UTF-8 |
| *padding* | zeros até um múltiplo de `PAD_BYTES` |

`Chunk.ler(byte[])` é o leitor inverso. Lê o magic, a versão e os n registos e ignora o resto, por isso o *padding* nunca é confundido com dados. O *padding* esconde o tamanho exato do conteúdo: quem vê o `.bin` só fica a saber quantos blocos de 4096 bytes o chunk tem.

### Cifra e identificação (`ChunkCrypto` e `Sealed`)

Cada chunk tem um `salt` de 32 bytes e um `nonce` de 12 bytes, ambos aleatórios.

- **DEK** = HKDF-SHA256(MK, salt, info = `"tpf-chunk-v1"`): primeiro o *extract*, PRK = HMAC-SHA256(salt, MK); depois um único bloco de *expand*, DEK = HMAC-SHA256(PRK, info ‖ `0x01`), que dá 32 bytes. Esta implementação foi validada com o vetor de teste 1 do RFC 5869 (`hkdfVetorRfc5869`).
- **Cifra:** AES-256-GCM com a DEK, o `nonce` e uma *tag* de 128 bits, aplicado ao chunk serializado com *padding*.
- **AAD** = `"tpf-v1"` ‖ `keyVersion` (4 bytes, *big-endian*) ‖ `salt` ‖ `nonce`, com `keyVersion` = 1. Assim, quem trocar o salt, o nonce ou a versão no `.hdr` faz falhar o GCM.
- **`chunkId`** = SHA-256, em hexadecimal, do cifrado com a *tag* incluída.
- **`selados/<chunkId>.bin`** contém o cifrado. **`selados/<chunkId>.hdr`** contém `keyVersion;saltB64;nonceB64`, por exemplo `1;6UbFDY...;6EKsBc...`. Nenhum dos dois tem texto dos registos nem informação sobre as chaves além do salt e do nonce, que não são segredos.

Uma DEK diferente por chunk faz com que o nonce de 12 bytes nunca se repita com a mesma chave, mesmo com muitos chunks. Também deixa preparada a rotação de chaves através do `keyVersion`.

`Sealed.open(mk)` verifica, por esta ordem: (1) o SHA-256 do conteúdo é igual ao id; (2) o `keyVersion` é conhecido; (3) o GCM autentica. Qualquer falha lança `ChunkInvalidoException`.

A `master.key` tem 32 bytes de `SecureRandom` e é criada no primeiro arranque com permissões `rw-------`. Se existir com outro tamanho, o líder recusa arrancar. A master key nunca sai do líder: as réplicas só recebem o `.bin` e o `.hdr`.

## Sincronização entre threads

Há quatro origens de threads:

1. **JDA**: os comandos `/registar`, `/rajada`, `/estado`, `/replica-token` e `/replica-remover`.
2. **Hub WebSocket**: as callbacks `onOpen`, `onMessage` e `onClose`. Com o Java-WebSocket, ligações diferentes podem ser tratadas em paralelo.
3. **Temporizadores** (`ScheduledExecutorService` com 2 threads, em `Lider`): o `atualizarEstados` a cada `PERIODO_HB_MS / 2`, a selagem por tempo e a expiração de `ACK_TIMEOUT_MS` de cada ronda. Cada `/rajada` corre ainda numa thread própria, `tpf-rajada`.
4. **Thread principal**: o arranque e, no modo consola, a leitura do teclado.

| Estrutura | Quem lhe acede | Proteção |
|---|---|---|
| `ReplicaRegistry` (estado, quota, usados, reservados de cada réplica) | WebSocket (HB, INVENTARIO), temporizadores (estados, timeout), `Replicador`, JDA (`/estado`, `/replica-remover`) | todos os métodos públicos são `synchronized`. `reserveAndChoose` escolhe e reserva na mesma secção crítica |
| `Catalog` | `Replicador` (WebSocket e temporizadores), `Arquivo` no arranque, JDA (`/estado`) | métodos `synchronized`. Cada alteração reescreve o ficheiro antes de libertar o lock. As leituras devolvem cópias |
| `Replicador.escritas` (tentadas, pendentes e confirmadas de cada chunk) | selagem (JDA ou temporizador), ACK (WebSocket), timeout (temporizador) | métodos `synchronized` no `Replicador` |
| `PubSubHub.subscricoes`, `tokens`, ligações autenticadas | WebSocket, JDA (`/replica-token`, `/replica-remover`), `Replicador` (`publish`) | `ConcurrentHashMap` e conjuntos concorrentes |
| `PubSubHub.chaves` + `replicas.txt` | WebSocket (PROVA), JDA (`/replica-remover`) | `synchronized (hub)`. Consumir o token, acrescentar a chave e gravar o ficheiro formam uma única operação, por isso duas ligações com o mesmo token não se registam as duas |
| estado de uma ligação (fase NOVA/DESAFIADA/AUTENTICADA, nonce) | callbacks dessa ligação | `synchronized` no objeto `Ligacao` |
| `registos.log`, próximo LSN e chunk aberto (`Arquivo`) | JDA (`/registar`, `#arquivo`), `tpf-rajada`, temporizador de selagem | `synchronized` no `Arquivo`. Escrever, fazer `fsync`, atribuir o LSN e juntar ao chunk são uma só secção crítica, por isso a selagem nunca corre ao mesmo tempo que um registo novo. A replicação é chamada fora deste lock |
| `eventos-lider.txt` | todas | `Eventos.registar` é `synchronized` |

A ordem dos locks é sempre a mesma: `Arquivo` → `Replicador` → `ReplicaRegistry` / `Catalog`. O registry e o catálogo nunca chamam as outras classes, e o hub não chama o `Replicador` enquanto tem o seu próprio lock. Com uma ordem fixa não há ciclos, logo não há *deadlock*. O `publish` dentro do lock do `Replicador` não bloqueia, porque o `send` do Java-WebSocket só põe a mensagem numa fila.

Na réplica, as callbacks do `java.net.http.WebSocket` limitam-se a juntar os fragmentos de cada mensagem. Um `STORE` grande chega em vários `onText` com `last = false`. Depois de juntar a mensagem, a callback passa-a para uma única thread (`exec`), que trata do protocolo, das escritas em disco, dos heartbeats e das religações. Como só essa thread altera o estado (`usados`, `backoff`, ligação atual), a réplica não precisa de mais locks. A exceção são os envios: o `java.net.http.WebSocket` não aceita um `sendText` enquanto o anterior ainda não terminou, por isso os envios são encadeados num `CompletableFuture`.

## Experiências

As medições abaixo foram feitas com as réplicas reais (`java.net.http.WebSocket`) e o líder em modo `--consola`, compilado com as bibliotecas reais do `pom.xml` (Java-WebSocket 1.6.0, JDA 5.6.1, JUnit 5.10.2). Os 14 testes (`mvn test`) passam, e as experiências 1 (token reutilizado), 2, 3, 4, 5, 8 e 10 foram repetidas com estas bibliotecas, com os mesmos resultados. **Falta confirmar no Discord** a resposta efémera do `/replica-token` e a restrição ao papel `admin-arquivo` `[A CONFIRMAR NO SERVIDOR]`.

### E2-02

1. **Testes de `ChunkCrypto` e do formato do chunk:** 14 testes, todos a passar. Cobrem a ida e volta, um byte alterado (com o id original e com o id recalculado), o salt, o nonce, o `keyVersion` e a master key diferentes, o vetor do RFC 5869, o *padding* e os casos de `;` e de quebras de linha no texto.
2. **Um registo:** `/registar` devolveu o LSN 1 com a linha já presente em `registos.log`. Logo a seguir não havia nada em `selados/`; uns 5 s depois apareceu o chunk (4112 bytes = 1 × 4096 + 16 de *tag*).
3. **`/rajada 500 0`:** foram selados 3 chunks. Os dois primeiros foram selados por tamanho (LSN 1–231 e 232–461, com 69 648 bytes = 17 × 4096 + 16 cada) e o último por tempo (LSN 462–500, com 12 304 bytes = 3 × 4096 + 16).
4. **Nomes e texto em claro:** o SHA-256 de cada `.bin` é igual ao nome do ficheiro. `grep -r` pelos textos registados em `selados/` e em `dados-*` não encontrou nada.
5. **`java tpf.VerificarSelados`:** abriu os 4 chunks e recuperou os 502 registos (LSN, autor, canal e texto) iguais aos do `registos.log`, com 0 falhas. Depois de alterar um byte num `.bin`, deu `FALHA ... hash do conteúdo diferente do id`.
6. **`kill -9` com 2 registos por selar:** no arranque seguinte, o líder registou `ARRANQUE;502 registos em registos.log; próximo LSN 503; 2 por selar` e selou o chunk com os LSN 501–502. O registo seguinte recebeu o LSN 503, sem repetições nem saltos.
7. **`master.key` com 31 bytes:** o líder recusou arrancar.

### E2-03

As falhas de propósito ativam-se na réplica com `-Dtpf.falha=...`. Os valores possíveis são `hash-errado`, `id-alheio:<outro>`, `chave-errada`, `sub-alheio:<outro>`, `pub-alheio:<outro>` e `quota-anunciada:<n>`.

1. **Registo.** Três réplicas com tokens diferentes ficaram em `replicas.txt`. Reutilizar o token de `r1` com o id `rx` deu `ERRO;TOKEN-USADO`. Um token com mais do que a validade (testado com `-Dtpf.tokenValidadeMs=8000`) deu `ERRO;TOKEN-EXPIRADO`. Uma PROVA assinada com outra chave (`chave-errada`) deu `ERRO;PROVA inválida`. Nenhuma destas réplicas entrou em `replicas.txt`.
2. **Estados.** Depois de matar `r3`, o líder registou `VIVA -> SUSPEITA -> MORTA`, e o `/estado` mostrou-a como MORTA. Depois de a relançar, registou `INVENTARIO r3 3 chunks` e `MORTA -> VIVA`.
3. **Religação.** Com o líder desligado, `eventos-r1.txt` mostra `RELIGAR 1000, 2000, 4000, 8000, 16000`, seguido de `LIGADO` quando o líder voltou. Com mais tempo o intervalo chega aos 30000.
4. **Rajada.** `/rajada 500 0` com 3 réplicas: os 3 chunks ficaram `DURAVEL` com 3 cópias, cada réplica tinha todos os `.bin` de `selados/` e o SHA-256 de cada `.bin` coincide com o nome. O `catalogo.txt` sobreviveu ao reinício do líder.
5. **Colocação** (`java tpf.ExperienciaColocacao`, 10 000 chunks, quotas de 8, 2, 4 e 6 MB):

   | α | 8 MB | 2 MB | 4 MB | 6 MB |
   |---|---|---|---|---|
   | 0 | 24,7 % | 25,6 % | 24,7 % | 24,9 % |
   | 1 | 39,7 % | 10,4 % | 19,9 % | 30,0 % |
   | 2 | 53,5 % | 3,6 % | 13,1 % | 29,9 % |

   O valor esperado é peso / soma dos pesos, com peso = livre^α. Isso dá 40 / 10 / 20 / 30 % com α = 1 e 53,3 / 3,3 / 13,3 / 30 % com α = 2. A explicação é que −ln(u), com u uniforme em ]0,1[, segue uma exponencial de parâmetro 1. Dividir o peso por uma exponencial e ficar com o máximo equivale a escolher cada réplica com probabilidade proporcional ao seu peso.
6. **Menos de R réplicas.** Com 2 réplicas vivas, o chunk ficou `DURAVEL` e subreplicado (`SUBREPLICADO 2/3`, até esgotar as 3 rondas). Com 1 réplica viva, ficou `SELADO` e subreplicado (1/3).
7. **Quota.** Uma réplica com quota de 65 000 bytes (abaixo de `MARGEM_BYTES`) nunca foi escolhida. Para provocar `QUOTA`, usou-se `quota-anunciada:8MB` numa réplica com quota real de 3000 bytes, o que simula um líder com uma vista desatualizada. A réplica registou `QUOTA <c> (0 + 4112 > 3000)` e não enviou ACK.
8. **Hash errado.** Com `d` a responder com o hash errado: `ACK-REJEITADO <c> d HASH`, o chunk ficou `DURAVEL` com as outras duas e `RONDA <c> 2` colocou a terceira cópia noutra réplica. Ao todo, os 6 chunks acabaram com 3 cópias válidas.
9. **ACK com id alheio.** Com `id-alheio:a`, o resultado foi `ACK-REJEITADO <c> e ID (mensagem diz a)`. Com `sub-alheio:a` e `pub-alheio:a`, o hub registou `ERRO;SUB/PUB não autorizado` e fechou a ligação.
10. **Atomicidade das reservas:** `java tpf.ExperienciaReservas` lança 200 threads que tentam reservar espaço, ao mesmo tempo, numa réplica onde só cabem 5 chunks. Exatamente 5 reservas foram aceites, e depois dos ACK o espaço livre não voltou a crescer.

## Questões de reflexão

**1. Porque é que o token é necessário, se a réplica já se autentica com Ed25519? O que acontece se um token for intercetado nos 10 minutos de validade?**

O Ed25519 prova que a réplica tem a chave privada que corresponde à chave pública que apresentou. Mas, no primeiro registo, a chave pública chega na própria mensagem `OLA`. Sem token, qualquer pessoa podia gerar um par de chaves e registar-se, porque a assinatura confere sempre com a chave que ela própria mandou. O token é o que liga o registo a uma decisão do administrador (o `/replica-token`, só para `admin-arquivo`): serve para **autorizar**, enquanto o Ed25519 serve para **autenticar** nas ligações seguintes.

Se alguém intercetar o token dentro dos 10 minutos e o usar primeiro, consegue registar uma réplica com uma chave sua. A réplica legítima depois falha com `TOKEN-USADO`, o que pelo menos torna o ataque visível. A réplica intrusa só recebe chunks cifrados, por isso não lê dados, mas pode aceitar cópias e não as guardar. Os desafios de posse dos próximos sprints servem para detetar isso, e o `/replica-remover` permite revogar a réplica. As defesas são a validade curta, o uso único, a entrega do token por um canal privado (a resposta é efémera) e, idealmente, TLS (`wss://`) entre a réplica e o hub.

**2. Porque é que a réplica assina o `id` e um prefixo juntamente com o nonce, e não apenas o nonce?**

- **O `id`:** liga a prova à identidade pedida no `OLA`. Se só o nonce fosse assinado, a assinatura não dizia nada sobre qual réplica pretende ser. Uma assinatura dada numa ligação de `r1` não serve para provar que se é `r2`, mesmo que alguém consiga fazer uma chave aparecer associada a dois ids.
- **O prefixo `"tpf-registo|"`:** faz a separação de domínios. Garante que a mesma chave Ed25519 nunca assina, neste contexto, uma mensagem que possa ser reaproveitada noutro protocolo ou noutra operação (por exemplo, os desafios de posse dos próximos sprints). Sem o prefixo, um adversário podia pedir à réplica que assinasse um "desafio" escolhido por ele noutra parte do sistema e depois usar essa assinatura como `PROVA`.
- **O nonce:** novo em cada ligação e descartado ao fim de uma tentativa, impede que se repita uma PROVA antiga.

**3. Porque é que a escolha e a reserva têm de acontecer na mesma secção sincronizada? Dê um exemplo de execução que falharia sem isso.**

A escolha depende do espaço livre, e a reserva altera esse espaço. Se as duas operações estiverem em secções separadas, outra thread pode escolher com base num valor que já ficou desatualizado. Um exemplo: a réplica X tem 100 KB livres (já descontada a margem) e são selados dois chunks de 80 KB ao mesmo tempo, um pelo temporizador e outro por tamanho, a partir do `/rajada`.

1. A thread A calcula os candidatos, vê X com 100 KB livres e escolhe-a.
2. A thread B faz o mesmo, ainda antes de A reservar, vê os mesmos 100 KB e também escolhe X.
3. A reserva 80 KB e B reserva outros 80 KB. X fica com 160 KB prometidos para 100 KB livres.

O segundo `STORE` acaba em `QUOTA`, o chunk perde uma cópia e é preciso outra ronda. No pior caso, ultrapassa-se a quota que o voluntário ofereceu. Com tudo dentro do mesmo `synchronized`, B já vê os 80 KB reservados por A, conclui que X só tem 20 KB livres e escolhe outra réplica. A `ExperienciaReservas` mostra isto: com 200 threads, só 5 reservas passam.

**4. Porque é que a durabilidade exige um mínimo absoluto (`W_MIN`) e também a maioria de R? O que muda com `R = 5`? Que risco se corre com W = 1, e que custo teria exigir R confirmações?**

- **A maioria de R** faz a exigência crescer com o grau de replicação: um chunk é durável quando mais de metade das cópias pretendidas existe.
- **O `W_MIN`** é um limite de baixo que não depende da configuração. Com R = 1 ou R = 2 a maioria seria 1 ou 2. Com `/config r 1` seria possível declarar um chunk durável com uma só cópia, numa réplica voluntária que pode desaparecer a qualquer momento. `W_MIN = 2` garante sempre pelo menos duas cópias em máquinas diferentes antes de se dizer "durável".
- **Com R = 5:** max(2, 3) = 3. Passam a ser precisos 3 ACK. O sistema aguenta mais falhas antes de perder dados, mas a escrita demora mais a ficar durável e consome mais espaço.
- **Com W = 1:** o chunk era dado como durável assim que uma réplica respondesse. Se essa réplica falhar antes de existirem outras cópias (e as réplicas são voluntárias, não confiáveis), os dados perdem-se, apesar de terem sido anunciados como seguros.
- **Exigir R confirmações:** a durabilidade ficava presa à réplica mais lenta ou que estivesse em baixo. Com uma única réplica morta, nenhum chunk chegava a DURAVEL. Perdia-se disponibilidade de escrita e a latência dependia sempre do pior caso. A solução escolhida aceita DURAVEL com a maioria e continua as rondas em segundo plano até chegar a R.

**5. Num sistema com vários escritores, uma maioria serve para garantir consistência (quórum). Porque é que aqui não há esse problema?**

O quórum de maioria existe para que duas escritas concorrentes sobre o mesmo objeto se cruzem em pelo menos uma réplica (W + R > N), de modo que uma leitura veja sempre a versão mais recente. Aqui esse conflito não pode acontecer:

- **Há um único escritor:** só o líder cria chunks.
- **Os chunks são imutáveis:** depois de selado, um chunk nunca muda, logo não há "versão antiga" nem "versão nova" do mesmo chunk.
- **O nome é o hash do conteúdo:** duas cópias com o mesmo `chunkId` são forçosamente iguais, e qualquer cópia diferente é detetada ao verificar o SHA-256.

Qualquer cópia válida é, por isso, a cópia certa. A maioria é usada só pela **durabilidade** (quantas cópias sobrevivem a falhas), não pela consistência.

**6. Qual é o efeito de α na distribuição? Com α = 0, o espaço livre ainda influencia a escolha de alguma forma?**

O α controla o peso que o espaço livre tem. A probabilidade de uma réplica ser a primeira escolha é livre^α / Σ livre^α:

- **α = 1:** a probabilidade é proporcional ao espaço livre (40/10/20/30 %).
- **α = 2:** as réplicas grandes são ainda mais favorecidas (53/3/13/30 %).
- **α = 0:** todas as réplicas têm o mesmo peso e a distribuição fica uniforme (cerca de 25 % cada).

Mesmo com α = 0, o espaço livre continua a contar de outra forma: como **filtro**. Uma réplica só é candidata se `livre >= tamanho + MARGEM_BYTES`, e o livre já desconta as reservas. Uma réplica cheia deixa de ser escolhida, só que, entre as candidatas, a quantidade de espaço já não altera a probabilidade.

**7. Porque é que a réplica só pode enviar `ACK` depois de gravar os ficheiros com `ATOMIC_MOVE`?**

O ACK é uma promessa ao líder: "tenho esta cópia em disco". O líder usa-o para declarar o chunk DURAVEL e, mais tarde, vai contar com essa cópia para recuperar dados.

- **Se o ACK saísse antes de gravar** e a réplica falhasse logo a seguir, o líder contaria com uma cópia que não existe. A durabilidade anunciada seria falsa.
- **O `ATOMIC_MOVE` a partir de um ficheiro temporário** garante que `<chunkId>.bin` ou existe inteiro ou não existe. Se a réplica cair a meio da escrita, fica só um `.tmp`, que é apagado no arranque, e nunca um `.bin` truncado com um nome válido.

Assim, o INVENTARIO e as verificações seguintes nunca encontram ficheiros meio escritos. O `.hdr` é gravado antes do `.bin`, para que a existência do `.bin` signifique sempre que o chunk está completo.

**8. Porque é que o líder usa o id autenticado da ligação, e não o `<id>` escrito no `ACK`?**

O `<id>` dentro da mensagem é texto que o cliente controla e pode escrever o que quiser. O id da ligação foi provado no desafio-resposta Ed25519. Se o líder confiasse no campo da mensagem, a réplica `e` podia mandar `ACK;a;<chunk>;<hash>` e fazer o líder registar uma cópia em `a` que `a` nunca guardou. Bastaria uma réplica maliciosa para tornar chunks DURAVEL sem cópias reais. Por isso o ACK só é aceite se o id da mensagem for igual ao da ligação e se essa réplica tiver recebido o `STORE` (experiência 9).

## Limitações conhecidas

- Um ACK que chega depois do fim da ronda (`FORA-DE-TEMPO`) é rejeitado, mesmo que a réplica tenha gravado o chunk. Essa cópia "a mais" fica para a reconciliação do próximo sprint, que vai usar o `INVENTARIO`.
- Depois de um reinício, os chunks `SELADO` com menos de R cópias não voltam a ser replicados. Isso também fica para a reconciliação.
- Os tokens expirados ou usados ficam em memória até o líder reiniciar.
- O `registos.log` cresce sem limite. Não há compactação nem rotação, porque o enunciado não as pede.
