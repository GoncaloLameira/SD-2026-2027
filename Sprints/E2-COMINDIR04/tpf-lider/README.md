# tpf-lider

Aplicação líder do Trabalho Prático Final de Sistemas Distribuídos.

Este README cobre três sprints:

- **E2-02 (caminho de escrita local):** cada registo é gravado em `registos.log` com `fsync` antes de o líder responder. Os registos são juntados em chunks, que são selados por tamanho ou por tempo, cifrados com AES-256-GCM (com uma chave derivada por HKDF) e guardados em `selados/` com o nome igual ao SHA-256 do conteúdo.
- **E2-03 (comunicação com as réplicas):** o líder passou a ter um hub pub/sub sobre WebSocket (`PubSubHub`), no mesmo processo do `LeaderBot`. As réplicas voluntárias (projeto `tpf-replica`) registam-se com um token de uso único e autenticam-se por desafio-resposta Ed25519. Cada chunk selado é colocado em R réplicas, e o catálogo regista onde ficaram as cópias.
- **E2-04 (manutenção, manifesto e recuperação):** um reconciliador periódico (`Reconciler`) repõe cópias perdidas, remove as cópias em excesso, faz desafios de posse e publica um manifesto (cópia cifrada e versionada do catálogo) nas réplicas. O `/recuperar` lê um intervalo de LSN só a partir das réplicas, e um líder que perdeu o disco reconstrói `catalogo.txt` e `registos.log` só com `master.key` e `replicas.txt` (`recuperarTudo`). A ferramenta `ArquivoCheck` analisa o resultado.

## Configuração

Criar um ficheiro `.env` na raiz do projeto com:

```
DISCORD_TOKEN=<token_do_bot>
```

O ficheiro `.env` não deve ser adicionado ao repositório. O mesmo vale para `master.key`, `registos.log`, `replicas.txt`, `catalogo.txt`, `selados/`, `desafios.txt`, `manifesto-versao.txt` e `eventos-*.txt`, que são dados de execução.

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
| `RECONCILIACAO_MS` | `tpf.reconciliacao` | 5000 |
| `MANIFESTO_MS` | `tpf.manifesto` | **30000** (escolha do grupo, ver abaixo) |
| `ESPERA_MANIFESTO_MS` | `tpf.esperaManifesto` | 10000 |
| `REPARACOES_POR_RONDA` | `tpf.reparacoes` | 20 |
| `DESAFIOS_POR_CHUNK` | — | 8 |
| `DESAFIO_BYTES` | — | 1024 |
| `Reconciler.INVENTARIO_MS` | `tpf.inventario` | 60000 (escolha do grupo: `INVENTARIO?` dirigido a uma réplica VIVA sem inventário há mais do que isto) |
| `ADOTAR_DESCONHECIDOS` | `tpf.adotar` | `true` (escolha do grupo, ver recuperação total) |
| `FALHA` | `tpf.falha` | vazio (falhas injetadas, ver Experiências) |

A maioria não é uma constante. `Wire.maioria()` calcula ⌊R/2⌋+1 e `Wire.acksNecessarios()` devolve `max(W_MIN, ⌊R/2⌋+1)`, que dá 2 com R = 3 e 3 com R = 5. As duas funções leem sempre o R atual, que o `/config r` altera em execução (`Wire.R` é `volatile`).

**Porquê `MANIFESTO_MS` = 30 s.** O manifesto já é publicado sempre que o catálogo muda (no máximo uma vez por ronda, ou seja, a cada `RECONCILIACAO_MS` = 5 s), por isso a publicação periódica não serve para manter o manifesto atualizado: serve só para entregar a versão atual às réplicas que estavam desligadas ou que a perderam. Além disso, o reconciliador reenvia a última versão a qualquer réplica VIVA cujo `HB` anuncie uma versão anterior. Um valor mais baixo gastaria rede sem ganho: cada publicação manda o catálogo inteiro (com *padding* a 4096 bytes) a todas as réplicas vivas, e uma versão nova incrementa o contador. Um valor muito mais alto não muda a perda de dados (que depende das alterações, não do período), mas atrasa a chegada do manifesto a uma réplica que regressou e não recebeu nenhuma alteração entretanto. 30 s fica abaixo do `BACKOFF_MAX_MS` das réplicas, de modo que uma réplica que volta recebe o manifesto pouco depois de se religar.

## Execução

Executar a classe `tpf.LeaderBot` (por exemplo, a partir do IDE). O hub arranca antes do Discord, no porto 8765.

- **Compilação e testes:** `mvn package` (ou o painel Maven do IntelliJ, que traz o Maven incluído) compila e corre os testes. `mvn test` corre `ChunkCryptoTest` e `ChunkTest` (E2-02) e `ManutencaoTest` (E2-04: mensagens novas, manifesto, métodos do catálogo e desafios de posse), 21 testes JUnit 5.
- **Verificação dos chunks:** `java tpf.VerificarSelados`, executado na pasta do líder, abre todos os chunks de `selados/` com a master key e compara os registos com os do `registos.log`.
- **Análise do arquivo (E2-04):** `java -cp target/classes tpf.ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]`. Só lê ficheiros. Ver a secção ArquivoCheck.

**Modo consola (sem Discord).** `java tpf.LeaderBot --consola` arranca o hub e lê comandos do teclado: `token`, `estado`, `registar <texto>`, `rajada <n> <ms>`, `remover <id>`, `config r <n>`, `recuperar <de> <ate>` e `sair`. Este modo foi útil para correr as experiências sem depender do bot.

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

### Demonstração distribuída (réplicas nos computadores do grupo)

O hub escuta em todas as interfaces (`0.0.0.0:8765`). No arranque, o líder escreve os endereços a dar aos colegas:

```
HUB;a escutar no porto 8765; réplicas noutros computadores: ws://192.168.1.23:8765 (Intel(R) Wi-Fi 6 AX201 160MHz)
```

**No computador do líder** (uma vez):

1. Abrir a porta 8765 na firewall. Em Windows, na primeira execução aparece o aviso do Windows Defender para o `java.exe`: aceitar em **redes privadas**. Em alternativa, numa PowerShell como administrador:
   `New-NetFirewallRule -DisplayName "tpf-hub" -Direction Inbound -Protocol TCP -LocalPort 8765 -Action Allow`.
   Em Linux: `sudo ufw allow 8765/tcp`.
2. Arrancar o `LeaderBot` (no IDE, ou `mvn -q compile exec:java -Dexec.mainClass=tpf.LeaderBot`) e gerar um `/replica-token` por colega.

**Em cada computador com réplicas** (só é preciso Java 17 ou superior, sem Maven nem dependências):

```
# o jar é gerado com "mvn package" no tpf-replica e pode ser copiado para os colegas
java -jar tpf-replica-1.0-SNAPSHOT.jar A ws://192.168.1.23:8765 8MB <token>   # 1.ª vez
java -jar tpf-replica-1.0-SNAPSHOT.jar A ws://192.168.1.23:8765 8MB           # seguintes
```

- Cada réplica tem de ter um id diferente em todo o grupo (A, B, C, D, E). Os dados ficam em `dados-<id>/` na pasta de onde se lançou, e a chave Ed25519 também. Para reutilizar a mesma réplica, lançar sempre da mesma pasta.
- **Rede:** todos têm de chegar ao IP do líder. Na mesma rede Wi-Fi doméstica ou num *hotspot* do telemóvel funciona diretamente. Em redes que isolam clientes (eduroam e muitas redes de faculdade), as ligações entre portáteis são bloqueadas. Nesse caso, usar um *hotspot* ou uma VPN entre pares (Tailscale, ZeroTier), em que o URL passa a ser `ws://<ip-da-vpn>:8765`.
- **Falhas para a demonstração:** `Ctrl+C` ou fechar o terminal da réplica (para o líder, o efeito é o mesmo de um `kill -9`: os HB param), `kill -9 <pid>` em Linux/macOS, `Stop-Process -Id <pid> -Force` em Windows. Para `kill -STOP`/`-CONT`, em Linux/macOS basta o próprio comando. Em Windows, a forma mais simples é desligar o Wi-Fi durante menos de 10 s (a réplica fica SUSPEITA e não há reparação) ou durante mais de 10 s (MORTA e reparação).
- **Relógios:** o `falhas.txt` do `ArquivoCheck` compara instantes escritos nos vários computadores com os eventos do líder. Para os tempos da secção 4 baterem certo, sincronizar os relógios antes (`w32tm /resync` em Windows; em Linux/macOS, o NTP costuma estar ativo) ou anotar o instante da falha no relógio do computador do líder.
- **Depois da demonstração**, para o `ArquivoCheck`: cada colega envia a sua pasta `dados-<id>/` e o `eventos-<id>.txt`. Põem-se todos numa pasta e corre-se `java -cp target/classes tpf.ArquivoCheck <pastaLider> <pastaComAsReplicas> falhas.txt`.

**Guião sugerido** (cerca de 5 min, com A, B, C e D em computadores diferentes):

1. `/estado`: quatro réplicas VIVA, cada uma num computador.
2. `/rajada 300 100`; a meio, o dono de B fecha a réplica. `/estado` mostra B SUSPEITA e depois MORTA, `<R` sobe e volta a 0 (`REPARACAO` nos eventos).
3. B volta: `REGRESSO` e `EXCESSO`/`REMOVIDO`, e o `/estado` mostra `>R 0`.
4. `/recuperar 1 50`: registos ordenados e réplicas usadas. Antes, um colega altera um byte num `.bin`: a resposta mostra a falha de integridade e a cópia é reposta.
5. `/config r 4` e `/config r 3`: o `/estado` mostra a convergência.
6. Recuperação total: parar o líder, apagar tudo exceto `master.key` e `replicas.txt`, voltar a arrancar. `RECUPERADO` e o `/estado` com o catálogo reconstruído.

## Comandos Discord

| Comando | Quem | Efeito |
|---|---|---|
| `/registar <texto>` | todos | grava o registo em `registos.log` (com `fsync`) e responde com o LSN |
| mensagem em `#arquivo` | todos | mesmo caminho que `/registar`. Mensagens de bots ou de outros canais são ignoradas |
| `/rajada <n> <intervaloms>` | admin-arquivo | injeta n registos sintéticos (cerca de 256 bytes cada) pelo mesmo método, por ordem |
| `/estado` | todos | estado, ocupação (usados/quota), número de chunks e versão do manifesto de cada réplica; totais de SELADO e DURAVEL; chunks com menos de R, exatamente R e mais de R cópias (em réplicas não MORTA); reparações em curso; versão do manifesto do líder |
| `/replica-token` | admin-arquivo | token de uso único, válido 10 min, com resposta efémera |
| `/replica-remover <id>` | admin-arquivo | revoga a chave (sai de `replicas.txt`), fecha a ligação e exclui a réplica da colocação. As cópias que tinha deixam de contar e o reconciliador repõe-nas |
| `/config r <n>` | admin-arquivo | altera R em execução (1 a 32). O reconciliador converge para o novo valor, reparando ou removendo cópias |
| `/recuperar <de> <ate>` | todos | lê o intervalo só a partir das réplicas e responde com os registos ordenados por LSN (em anexo `.txt` se não couberem numa mensagem), as réplicas usadas, as falhas de integridade e os LSN em falta. A resposta é adiada (`deferReply`) porque pode demorar mais do que os 3 s do Discord |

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
| `tpf-r-<id>` | líder | só a réplica `<id>` | `STORE` (também de reparação), `FETCH`, `DELETE`, `MANIFESTO`, `POSSE?`, `INVENTARIO?` dirigido |
| `tpf-ctl` | líder | todas as réplicas | difusões `MANIFESTO?` e `INVENTARIO?` (recuperação total) |
| `tpf-lider` | réplicas | líder, em processo | `HB`, `INVENTARIO`, `ACK`, `DATA`, `MANIFESTO` (resposta), `POSSE` |

O líder só aceita uma resposta em `tpf-lider` (`HB`, `INVENTARIO`, `ACK`, `DATA`, `POSSE`) se o campo `<replica>` for a identidade autenticada da ligação (`Lider.mesmaReplica`; no `ACK`, `Replicador.onAck`, como no E2-03).

### Conteúdo (dentro de `PUB;tpf-lider;...` ou publicado em `tpf-r-<id>`)

| Mensagem | Sentido |
|---|---|
| `HB;<id>;<usados>;<quota>;<versaoManifesto>` | réplica → líder, a cada `PERIODO_HB_MS` (E2-04: mais a versão do `manifesto.bin` guardado, 0 se nenhum) |
| `INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...` | réplica → líder: espontâneo depois de cada ligação autenticada (pedido `0`) e em resposta a `INVENTARIO?` |
| `STORE;<chunkId>;<hdrB64>;<binB64>` | líder → réplica, em `tpf-r-<id>` |
| `ACK;<id>;<chunkId>;<sha256>` | réplica → líder, só depois de gravar os ficheiros |
| `FETCH;<pedido>;<chunkId>` | líder → réplica. Sem o chunk, a réplica não responde |
| `DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | réplica → líder. A réplica não verifica nem corrige o que devolve |
| `DELETE;<chunkId>` | líder → réplica: apaga `.bin` e `.hdr` e regista `REMOVIDO` |
| `MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | líder → réplica (guardar) e réplica → líder (resposta a `MANIFESTO?`) |
| `MANIFESTO?;<pedido>` | líder → `tpf-ctl` |
| `INVENTARIO?;<pedido>` | líder → `tpf-r-<id>` ou `tpf-ctl` |
| `POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>` | líder → réplica |
| `POSSE;<replica>;<pedido>;<sha256(nonce \|\| bytes)>` | réplica → líder |

Cada mensagem do E2-04 é um `record` em `Wire` (`Wire.Fetch`, `Wire.Data`, `Wire.Delete`, `Wire.Manifesto`, `Wire.PedidoManifesto`, `Wire.PedidoInventario`, `Wire.Inventario`, `Wire.PedidoPosse`, `Wire.Posse`) com `encode()` e `decode(String)`. O `decode` lança `IllegalArgumentException` se o número de campos não for o esperado. O `<pedido>` é gerado pelo líder (`Pedidos`): um prefixo aleatório da execução mais um contador. A resposta só é entregue se o pedido ainda estiver pendente e vier da réplica a quem foi feito. Uma resposta atrasada (depois do timeout) ou de uma execução anterior do líder é descartada (`DATA-DESCARTADA`, `POSSE-DESCARTADA`).

## Ficheiros

| Ficheiro | Onde | Conteúdo |
|---|---|---|
| `registos.log` | líder | `lsn;instante;autor;canal;textoB64`, uma linha por registo |
| `replicas.txt` | líder | `id;chavePublicaB64`, uma linha por réplica |
| `catalogo.txt` | líder | `chunkId;lsnDe;lsnAte;tamanho;replicas;estado` |
| `selados/<chunkId>.bin` / `.hdr` | líder | chunk cifrado e `keyVersion;saltB64;nonceB64` |
| `master.key` | líder | 32 bytes, com permissões só do dono; nunca sai do líder |
| `desafios.txt` | líder | `chunkId;inicio;comprimento;nonceB64;esperado`, os desafios de posse ainda não usados |
| `manifesto-versao.txt` | líder | última versão de manifesto publicada |
| `registos.log.antes-recuperacao` | líder | cópia do `registos.log` que existisse antes de uma recuperação total |
| `eventos-lider.txt` | líder | `instante;evento;detalhe`, com os eventos `REGISTO`, `SELADO`, `STORE`, `ACK`, `ACK-REJEITADO`, `DURAVEL`, `SUBREPLICADO`, `RONDA`, `ESTADO`, `ERRO` e, no E2-04, `REPARACAO`, `EXCESSO`, `REMOVIDO`, `POSSE_OK`, `POSSE_FALHOU`, `POSSE_INCONCLUSIVO`, `INTEGRIDADE`, `INVENTARIO_FALTA`, `REGRESSO`, `MANIFESTO`, `MANIFESTO-*`, `ADOTADO`, `RECUPERADO`, `CONFIG`, ... |
| `dados-<id>/chave.priv` / `chave.pub` | réplica | par Ed25519 em PKCS#8 e X.509, com permissões só do dono |
| `dados-<id>/<chunkId>.bin` / `.hdr` | réplica | só bytes cifrados e o cabeçalho |
| `dados-<id>/manifesto.bin` | réplica | a mensagem `MANIFESTO` de versão mais alta recebida (cifrada; a réplica não a consegue abrir) |
| `eventos-<id>.txt` | réplica | `ARRANQUE quota=...`, `LIGADO`, `DESLIGADO`, `RELIGAR <ms>`, `STORE`, `QUOTA`, `FETCH`, `REMOVIDO`, `MANIFESTO`, `ERRO` |

`replicas.txt`, `catalogo.txt`, `desafios.txt`, `manifesto-versao.txt`, `registos.log` reconstruído, `manifesto.bin` e os ficheiros dos chunks são sempre escritos da mesma forma: primeiro num ficheiro temporário na mesma pasta e depois com `Files.move(..., ATOMIC_MOVE, REPLACE_EXISTING)`. Quem lê vê a versão antiga ou a nova, nunca um ficheiro escrito a meio. O temporário tem de ficar na mesma pasta porque um `ATOMIC_MOVE` entre sistemas de ficheiros diferentes não é possível.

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

## Manutenção e recuperação (E2-04)

As réplicas continuam a guardar só texto cifrado e nunca decifram nada, nem chunks nem manifestos. A integridade verifica-se pelo hash (`chunkId = SHA-256(texto cifrado)`), que qualquer um pode calcular. A autenticidade verifica-se pela tag GCM, que só o líder consegue verificar.

### Réplica (`ReplicaService`)

| Mensagem recebida | O que a réplica faz |
|---|---|
| `FETCH` | lê `<chunkId>.bin` e `.hdr` e responde `DATA`. Se o chunk não existir, não responde. Não verifica nem corrige o conteúdo |
| `DELETE` | apaga `.bin` (primeiro) e `.hdr`, desconta o espaço usado e regista `REMOVIDO` |
| `MANIFESTO` | guarda em `manifesto.bin` **só se a versão for superior** à guardada, com escrita atómica (temporário + `ATOMIC_MOVE`). Confirma o hash, mas não consegue (nem precisa de) verificar o GCM. A versão guardada vai no campo `<versaoManifesto>` do `HB` e é relida do disco no arranque |
| `MANIFESTO?` | responde com a mensagem `MANIFESTO` guardada, tal como está |
| `INVENTARIO?` | responde `INVENTARIO` com os `chunkId` presentes. Também o envia espontaneamente (pedido `0`) depois de cada ligação autenticada |
| `POSSE?` | lê `comprimento` bytes a partir de `inicio` do `.bin` e responde `SHA-256(nonce ‖ bytes)`. Sem o chunk, não responde |

O `manifesto.bin` não conta para a quota e não aparece no inventário, que só lista ficheiros cujo nome é um `chunkId` válido.

### Catálogo e manifesto (`Catalog`, `Manifesto`)

- `Catalog.paraManifesto()` serializa o catálogo inteiro: uma linha de cabeçalho `TPF-CATALOGO;1;<nChunks>` seguida das linhas de `catalogo.txt`. `Catalog.deManifesto(byte[])` faz o inverso, substitui o catálogo e grava-o de forma atómica.
- `Manifesto.selar(mk, versao, catalogo)` constrói o texto em claro `TPF-MANIFESTO;1;<versao>;<comprimento>\n` + catálogo + zeros até um múltiplo de `PAD_BYTES`, e cifra-o com o `ChunkCrypto.selar` dos chunks (mesmo HKDF com salt novo, AES-256-GCM e `aad`). O `chunkId` do manifesto é o SHA-256 do texto cifrado.
- **A versão vai duas vezes**: em claro na mensagem (as réplicas precisam dela para guardarem só a mais alta) e dentro do texto cifrado. `Manifesto.abrir` verifica (1) o hash **antes** de decifrar, (2) a versão da chave, o `aad` e a tag GCM e (3) se a versão cifrada é igual à anunciada. Sem o passo 3, uma réplica podia reanunciar um manifesto antigo com um número de versão alto. Com ele, teria de alterar o texto cifrado e o GCM falhava.
- A versão é um inteiro crescente guardado em `manifesto-versao.txt`. Cada publicação usa `max(versão guardada, maior versão anunciada nos HB) + 1`. Depois de uma recuperação total, a versão passa a ser a mais alta que autenticou (`Reconciler.definirVersaoMinima`), por isso a seguinte é sempre superior e as réplicas aceitam-na.
- Métodos usados pelo reconciliador: `adicionarReplica`, `removerReplica`, `chunksEntre(lsnDe, lsnAte)`, `copiasNaoMortas(chunkId, registry)` e `chunksDe(replica)`. Todas as alterações reescrevem `catalogo.txt` de forma atómica e incrementam uma `geracao`, que o reconciliador usa para saber se o catálogo mudou desde a última publicação.

### Reconciliador (`Reconciler`)

`ronda()` corre a cada `RECONCILIACAO_MS` numa thread própria (`tpf-reconciliador`). Cada passo está isolado num `try`, de modo que um erro num deles não impede os seguintes.

0. **`pedirInventarios()`** (escolha do grupo): envia `INVENTARIO?` dirigido às réplicas VIVA que não mandam inventário há mais de `INVENTARIO_MS` (60 s). É assim que um `.bin` apagado à mão numa réplica que não se religa acaba por ser detetado.
1. **`repararSubreplicados()`**: para cada chunk sem escrita ou reparação em curso, conta as cópias em réplicas não MORTA (VIVA e SUSPEITA). Se houver menos de R, regista `SUBREPLICADO` (uma vez, enquanto o problema durar) e põe o chunk numa fila de prioridade (menos cópias primeiro, depois o LSN mais antigo). Repara até `REPARACOES_POR_RONDA` chunks:
   - `reserveAndChoose(chunkId, tamanho, R − n, exclude)`, com `exclude` = todas as réplicas que o catálogo diz terem o chunk;
   - os bytes vêm de `selados/` (com o hash verificado). Se lá não estiverem, `FETCH` a uma réplica VIVA, com o hash verificado antes de reenviar (`Recovery.buscar` sem decifrar);
   - `STORE` através de `Replicador.enviarReparacao`. O `ACK` é tratado por `Replicador.onAck`, o mesmo caminho do E2-03: só é aceite se o destino estiver nas pendentes, e então acrescenta a réplica ao catálogo. Sem `ACK` em `ACK_TIMEOUT_MS`, a reserva é libertada (`REPARACAO-EXPIRADA`) e a ronda seguinte tenta outra vez;
   - regista `REPARACAO;<chunkId>;<origem>;<destino>`, em que a origem é `selados` ou o id da réplica.
2. **`removerExcesso()`**: se houver mais de R cópias não MORTA, regista `EXCESSO` e envia `DELETE` às réplicas VIVA com **menos espaço livre**, até sobrarem R. Cada remoção regista `REMOVIDO;<chunkId>;<replica>;EXCESSO`.
3. **`desafiarPosse()`**: um `POSSE?` por ronda, para um chunk e uma réplica VIVA escolhidos ao acaso, usando um desafio ainda não usado.
   - Os desafios são pré-calculados na selagem (`Replicador.onChunkSelado` → `Desafios.gerar`): `DESAFIOS_POR_CHUNK` intervalos aleatórios de `DESAFIO_BYTES`, cada um com um nonce de 16 bytes, guardados em `desafios.txt`. Um desafio usado sai do ficheiro. Quando os de um chunk acabam e o líder ainda tem o `.bin` em `selados/`, gera mais 8.
   - Resposta errada: `POSSE_FALHOU;…;RESPOSTA-ERRADA`, a cópia sai do catálogo e recebe `DELETE` (senão o próximo `INVENTARIO` voltava a pô-la no catálogo).
   - Sem resposta em `ACK_TIMEOUT_MS`: `POSSE_FALHOU;…;SEM-RESPOSTA` e a cópia sai do catálogo. **Exceção (escolha do grupo):** se, quando o tempo acaba, a réplica já não está VIVA, o resultado é `POSSE_INCONCLUSIVO` e a cópia mantém-se. O silêncio explica-se pela falha de comunicação, e retirar a cópia contrariava a regra de que uma réplica SUSPEITA não provoca reparações (ver Falha 4).
   - A reparação acontece na ronda seguinte.
4. **`publicarManifesto()`**: se o catálogo mudou desde a última publicação, ou se passaram `MANIFESTO_MS`, serializa, cifra, incrementa e grava a versão, envia `MANIFESTO` a todas as réplicas VIVA e regista `MANIFESTO;<versao>`. Entre publicações, reenvia a última versão às réplicas VIVA cujo `HB` anuncie uma versão anterior.

**`onInventario(replica, chunkIds)`**, chamado em cada `INVENTARIO`:

- regista `REGRESSO` se a réplica estava MORTA;
- acrescenta ao catálogo as cópias de chunks conhecidos que ainda lá não estavam (exceto as que receberam `DELETE` há menos de `4 × ACK_TIMEOUT_MS`, para um inventário antigo não desfazer uma remoção);
- envia `DELETE` dos chunks que o catálogo não conhece (`REMOVIDO;…;DESCONHECIDO`);
- retira do catálogo as cópias atribuídas à réplica que não vêm na lista (`INVENTARIO_FALTA`). Isto é seguro porque o hub trata as mensagens de cada ligação por ordem e a réplica só envia o `ACK` depois de gravar: uma cópia que entrou no catálogo por um `ACK` anterior está sempre no inventário seguinte.

`/config r <n>` só altera `Wire.R`. As rondas seguintes reparam ou removem até cada chunk ter exatamente R cópias.

### Recuperação parcial (`Recovery.recuperar`)

`recuperar(lsnDe, lsnAte)` devolve `List<Registo>`. O `recuperarDetalhado` devolve também as réplicas usadas, as falhas de integridade e os LSN em falta, que é o que o `/recuperar` mostra.

1. `catalogo.chunksEntre(lsnDe, lsnAte)`.
2. `pedirChunk(chunkId)` para cada chunk:
   - candidatas: réplicas não MORTA com o chunk no catálogo, ordenadas por `ReplicaRegistry.ordenarPorResposta`. O `HeartbeatMonitor` mantém uma média exponencial do atraso dos HB em relação ao período e outra do tempo de resposta medido em `FETCH`/`POSSE?`;
   - `FETCH` à primeira e espera por `DATA` até `ACK_TIMEOUT_MS`. Sem resposta, passa à seguinte (`FETCH-SEM-RESPOSTA`, sem `INTEGRIDADE`);
   - **`SHA-256(dados) = chunkId` antes de decifrar**, e só depois `ChunkCrypto.abrir` (versão de chave, `aad`, tag GCM) e `Chunk.ler`;
   - se o hash ou a autenticação falharem: `INTEGRIDADE;<chunkId>;<replica>;<motivo>`, a cópia sai do catálogo e é apagada (o reconciliador repõe-na), e tenta-se a réplica seguinte.
3. Os registos são filtrados pelo intervalo e devolvidos ordenados por LSN (`TreeMap`).
4. Se nenhuma cópia de um chunk for válida: `ERRO` e os LSN em falta aparecem na resposta. Os LSN acima do maior LSN do catálogo aparecem como "ainda não selados/replicados ou inexistentes".

A recuperação parcial não lê `selados/` nem `registos.log`: só usa o catálogo e as réplicas.

### Recuperação total (`Recovery.recuperarTudo`)

Corre no arranque, antes do Discord e do reconciliador, quando `master.key` existe e `catalogo.txt` não. Para esta condição significar mesmo "o disco perdeu-se", o primeiro arranque normal grava logo um `catalogo.txt` vazio.

1. O hub arranca e as réplicas de `replicas.txt` ligam-se com a autenticação do E2-03.
2. `MANIFESTO?` em `tpf-ctl`, com recolha durante `ESPERA_MANIFESTO_MS`. Cada `INVENTARIO` espontâneo (o sinal de que uma réplica acabou de se ligar e subscrever `tpf-ctl`) faz voltar a publicar `MANIFESTO?`, para que também essa réplica responda. Se ao fim da janela não tiver chegado nenhum manifesto, espera-se no máximo mais `BACKOFF_MAX_MS`, porque as réplicas podem estar no *backoff* de religação.
3. Cada manifesto é aberto com `Manifesto.abrir`. **É aceite o de versão mais alta que autentica.** Os antigos ficam como `MANIFESTO-IGNORADO …;antigo` e os adulterados ou forjados como `MANIFESTO-INVALIDO`.
4. `deManifesto`, depois `INVENTARIO?` em `tpf-ctl`, com uma espera de `ACK_TIMEOUT_MS` pelas respostas, e `onInventario` para cada inventário. Assim entram as alterações posteriores à versão do manifesto: cópias novas, cópias em falta e cópias em excesso. Os inventários que chegam durante a recuperação ficam guardados e são aplicados no fim.
   - **Adoção (escolha do grupo, `tpf.adotar=true`):** antes do `onInventario`, os chunks que as réplicas têm e o manifesto não conhece são pedidos e abertos. Os que autenticam com a master key foram criados por este arquivo (só o líder os consegue produzir) e entram no catálogo com o intervalo de LSN que contêm (`ADOTADO`). Isto cobre a janela entre um chunk ficar DURAVEL e a publicação do manifesto seguinte (até `RECONCILIACAO_MS`). Com `-Dtpf.adotar=false`, o comportamento é o literal do enunciado e esses chunks são apagados como desconhecidos.
5. `pedirChunk` para **todos** os chunks do catálogo. Cada chunk válido é gravado também em `selados/`, para as reparações seguintes não precisarem de `FETCH`, e ganha desafios de posse novos.
6. `registos.log` e `catalogo.txt` são reescritos de forma atómica. Se já existir um `registos.log`, fica uma cópia em `registos.log.antes-recuperacao`. A numeração continua em `max(último LSN do log, maior LSN do catálogo) + 1` (`Arquivo.iniciar`), para nunca se reutilizar um LSN de um chunk que não foi possível recuperar.
7. `RECUPERADO;<lsnDe>;<lsnAte>;<nRegistos>`.

**Janela de durabilidade.** Perdem-se os registos que estavam no chunk aberto e os de chunks selados ainda sem DURAVEL. Um registo pode ficar até `SELAGEM_MS` (5 s) no chunk aberto antes de ser selado por tempo, e depois até `ACK_TIMEOUT_MS` (4 s) à espera dos `ACK`: no pior caso perdem-se os registos dos últimos ~9 s, ou seja, ~9 s × (ritmo de escrita). Com escrita intensa, os chunks são selados por tamanho e a janela encurta: a 10 registos/s e com chunks de 8 KB (29 registos), cada chunk é selado a cada ~2,9 s. No ensaio 11(e) perderam-se 25 registos (LSN 241–265), todos do chunk aberto. Sem a adoção, a janela crescia até mais `RECONCILIACAO_MS` (5 s), o tempo entre um chunk ficar DURAVEL e o manifesto seguinte o incluir.

### Ferramenta `ArquivoCheck`

`java tpf.ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]` só lê ficheiros.

- `<pastaLider>`: lê `registos.log`, `catalogo.txt` e **todos** os `eventos-lider*.txt`. Antes de apagar o disco do líder, guarda-se o `eventos-lider.txt` como `eventos-lider-referencia.txt`, que é a execução de referência.
- `<pastaReplica>`: uma pasta `dados-<id>` ou a pasta de onde as réplicas foram lançadas (com várias `dados-<id>`). A quota vem da linha `ARRANQUE quota=` do `eventos-<id>.txt`.
- `falhas.txt`: linhas `<replica>;<instante>`, com o instante em ms ou em `yyyy-MM-dd HH:mm:ss[.SSS]`.
- R vem de `-Dtpf.r` (por omissão 3).

| Secção | Conteúdo |
|---|---|
| 1. Durabilidade | LSN com `REGISTO` nos eventos e ausentes do `registos.log` final, separados em *nunca selados*, *selados sem DURAVEL* e *DURAVEL* (estes são perda real e devem ser 0) |
| 2. Replicação final | por chunk: réplicas que o têm de facto (com o hash certo) e réplicas no catálogo; cópias corrompidas; contagens de < R, = R e > R; diferenças face ao catálogo |
| 3. Ocupação | por réplica: bytes usados, quota, percentagem e `STORE` recusados por `QUOTA`; média e desvio-padrão das percentagens |
| 4. Reparações | para cada falha: instante de `MORTA`, primeiro `REPARACAO`, último `ACK` correspondente, chunks reparados e, se houver `REGRESSO`, cópias removidas por excesso |
| 5. Zero-knowledge | procura, em todos os ficheiros das pastas das réplicas, todas as sequências de 9 bytes (mais de 8 caracteres) dos textos do `registos.log` |
| 6. Integridade | `INTEGRIDADE`, `POSSE_FALHOU` e `INVENTARIO_FALTA` por réplica e a primeira deteção |

## Sincronização entre threads

Há seis origens de threads:

1. **JDA**: os comandos `/registar`, `/rajada`, `/estado`, `/config`, `/replica-token` e `/replica-remover`. O `/recuperar` corre numa thread própria (`tpf-recuperar`), porque fica à espera das réplicas.
2. **Hub WebSocket**: as callbacks `onOpen`, `onMessage` e `onClose`. Com o Java-WebSocket, ligações diferentes podem ser tratadas em paralelo, mas as mensagens de uma mesma ligação são tratadas por ordem. É aqui que correm o `ACK`, o `INVENTARIO`, o `DATA` e o `POSSE`.
3. **Temporizadores** (`ScheduledExecutorService` com 2 threads, em `Lider`): o `atualizarEstados` a cada `PERIODO_HB_MS / 2`, a selagem por tempo e a expiração de `ACK_TIMEOUT_MS` de cada ronda e de cada reparação. Cada `/rajada` corre ainda numa thread própria, `tpf-rajada`.
4. **Reconciliador** (E2-04): uma thread própria, `tpf-reconciliador`, que corre `ronda()` a cada `RECONCILIACAO_MS`. Os timeouts dos `POSSE?` são tratados pela thread interna do `CompletableFuture.orTimeout`.
5. **Recuperação**: a recuperação total corre na thread principal, no arranque. A parcial corre na thread do `/recuperar` (ou da consola).
6. **Thread principal**: o arranque e, no modo consola, a leitura do teclado.

No E2-04 há quatro fontes de concorrência sobre o catálogo e o registo de réplicas: o reconciliador, as threads do hub (`ACK`, `INVENTARIO`, `POSSE`), a selagem e a recuperação.

| Estrutura | Quem lhe acede | Proteção |
|---|---|---|
| `ReplicaRegistry` (estado, quota, usados, reservados, versão do manifesto e tempo de resposta de cada réplica) | hub (HB, INVENTARIO, ACK, DATA, POSSE), temporizadores, `Replicador`, reconciliador, recuperação, JDA | todos os métodos públicos são `synchronized`. `reserveAndChoose` escolhe e reserva na mesma secção crítica. O registry nunca chama outras classes |
| `Catalog` | `Replicador` (ACK, no hub), reconciliador, recuperação, `Arquivo` (selagem e arranque), JDA (`/estado`) | métodos `synchronized`. Cada alteração (acrescentar ou retirar uma cópia, mudar o estado, substituir pelo manifesto) é feita inteira, com a escrita atómica do ficheiro, dentro de um único método. As leituras devolvem **cópias**. `copiasNaoMortas` tira a cópia com o lock do catálogo e só depois consulta o registry, fora do lock |
| `Replicador.escritas` (tentadas, pendentes e confirmadas de cada chunk, também nas reparações) | selagem, ACK (hub), timeouts (temporizador), reconciliador (`enviarReparacao`, `ocupado`) | métodos `synchronized` no `Replicador` |
| `Desafios` + `desafios.txt` | selagem (gerar), reconciliador (usar, regenerar), recuperação (gerar) | métodos `synchronized`. Cada alteração reescreve o ficheiro de forma atómica |
| `Pedidos` (pedidos pendentes → `CompletableFuture`) | quem pede (reconciliador, recuperação), hub (entrega da resposta), timeouts | `ConcurrentHashMap`. O `complete` de um `CompletableFuture` só tem efeito uma vez, e o pedido sai do mapa quando termina |
| `Reconciler`: versão do manifesto, última publicação | reconciliador, recuperação total (`definirVersaoMinima`), JDA (`/estado`) | métodos `synchronized` |
| `Reconciler`: DELETE recentes, últimos inventários, avisos já registados | reconciliador, hub (`onInventario`), recuperação (`apagar`) | `ConcurrentHashMap` |
| `Recovery`: manifestos e inventários recebidos durante a recuperação total | hub, thread principal | `synchronized` nos próprios mapas; flags `volatile` (`emCurso`, `recolherManifestos`) |
| `PubSubHub.subscricoes`, `tokens`, ligações autenticadas | hub, JDA, `publish` de todas as outras | `ConcurrentHashMap` e conjuntos concorrentes |
| `PubSubHub.chaves` + `replicas.txt` | hub (PROVA), JDA (`/replica-remover`) | `synchronized (hub)`. Consumir o token, acrescentar a chave e gravar o ficheiro formam uma única operação |
| estado de uma ligação (fase, nonce) | callbacks dessa ligação | `synchronized` no objeto `Ligacao` |
| `registos.log`, próximo LSN e chunk aberto (`Arquivo`) | JDA, `tpf-rajada`, temporizador de selagem | `synchronized` no `Arquivo`. A replicação é chamada fora deste lock |
| `Wire.R` | JDA (`/config`), todas as outras | `volatile`. Cada ronda lê R uma única vez no início |
| `eventos-lider.txt` | todas | `Eventos.registar` é `synchronized` |

**Como se evita que o reconciliador leia o catálogo a meio de um `ACK`.** O `ACK` é tratado em `Replicador.onAck`, com o lock do `Replicador`. Esse método chama `Catalog.confirmar`, que, com o lock do catálogo, acrescenta a réplica ao conjunto de cópias, passa o chunk a DURAVEL se for o caso e reescreve `catalogo.txt`, tudo dentro do mesmo `synchronized`. O reconciliador só lê o catálogo por métodos `synchronized` que devolvem cópias (`entradas()`, `copias()`, `copiasNaoMortas()`), por isso vê o estado de antes ou o de depois do `ACK`, nunca um intermédio (por exemplo, a réplica já acrescentada mas o estado ainda SELADO, ou o ficheiro a meio). Há ainda um segundo nível: o reconciliador salta os chunks com uma escrita inicial em curso ou com `STORE` de reparação pendentes (`Replicador.ocupado`). Assim, não conta como "em falta" uma cópia cujo `ACK` ainda vem a caminho, e não manda um segundo `STORE` para o mesmo chunk.

**Sem locks durante esperas.** O reconciliador e a recuperação nunca seguram um lock enquanto esperam por uma réplica (`FETCH`/`DATA`). Se segurassem, uma thread do hub que precisasse desse lock para tratar outra mensagem ficava bloqueada, e essa mensagem podia ser precisamente o `DATA` esperado.

A ordem dos locks é sempre a mesma: `Arquivo` → `Replicador` → `Catalog` / `ReplicaRegistry`. O registry e o catálogo nunca chamam as outras classes com o lock (o `copiasNaoMortas` consulta o registry depois de largar o lock do catálogo), e o hub não chama o `Replicador` enquanto tem o seu próprio lock. Com uma ordem fixa não há ciclos, logo não há *deadlock*. O `publish` dentro de um lock não bloqueia, porque o `send` do Java-WebSocket só põe a mensagem numa fila.

Na réplica, as callbacks do `java.net.http.WebSocket` limitam-se a juntar os fragmentos de cada mensagem. Um `STORE` grande chega em vários `onText` com `last = false`. Depois de juntar a mensagem, a callback passa-a para uma única thread (`exec`), que trata do protocolo, das escritas e remoções em disco, do manifesto, dos heartbeats e das religações. Como só essa thread altera o estado (`usados`, `versaoManifesto`, `backoff`, ligação atual), a réplica não precisa de mais locks. A exceção são os envios: o `java.net.http.WebSocket` não aceita um `sendText` enquanto o anterior ainda não terminou, por isso os envios são encadeados num `CompletableFuture`.

## Experiências

As medições abaixo foram feitas com as réplicas reais (`java.net.http.WebSocket`) e o líder em modo `--consola`, compilado com as bibliotecas reais do `pom.xml` (Java-WebSocket 1.6.0, JDA 5.6.1, JUnit 5.10.2). Os testes (`mvn test`) passam. No E2-03, as experiências 1 (token reutilizado), 2, 3, 4, 5, 8 e 10 foram repetidas com estas bibliotecas, com os mesmos resultados. **Falta confirmar no Discord** a resposta efémera do `/replica-token` e a restrição ao papel `admin-arquivo` `[A CONFIRMAR NO SERVIDOR]`.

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

### E2-04

**Condições.** O líder correu em modo `--consola` e as quatro réplicas (A, B, C, D) correram como processos locais, todos na mesma máquina (Windows 11, Java 21), compilados com `mvn package` (o Maven incluído no IntelliJ). As propriedades usadas foram `-Dtpf.porto=18765 -Dtpf.chunkMaxBytes=8192 -Dtpf.padBytes=1024`, para haver vários chunks com poucos registos (29 registos de `/rajada` por chunk, 9232 bytes por `.bin`). Os restantes parâmetros ficaram com os valores por omissão, salvo indicação em contrário (R = 3, α = 1). Em Windows não há `kill -9`/`-STOP`/`-CONT`. O `kill -9` foi feito com `Stop-Process -Force`, que termina o processo sem dar hipótese de limpeza, e o `-STOP`/`-CONT` com `NtSuspendProcess`/`NtResumeProcess`, que congela todas as threads do processo, como o `SIGSTOP`. Os 21 testes JUnit passam.

As falhas injetadas ativam-se com `-Dtpf.falha=<valor>`:

| Falha | Onde | Valor |
|---|---|---|
| 1. reserva de espaço desativada | líder | `sem-reserva` (nem `reservados`, nem `confirmarReserva`: o espaço só é atualizado pelo `HB`) |
| 2. `chunkId` sobre o texto em claro | líder | `id-claro` |
| 3. `ACK` antes de gravar e réplica terminada | réplica | `ack-antes` |
| 4. o reconciliador só conta réplicas VIVA | líder | `so-vivas` |
| 5. `recuperarTudo` aceita o primeiro manifesto | líder | `primeiro-manifesto` |
| 6. `nonce` fixo a zero | líder | `nonce-zero` |

1. **11(a) Figura 4.** Para seguir a figura à letra, este ensaio usou o tamanho de chunk por omissão (sem `-Dtpf.chunkMaxBytes`): os 90 registos ficaram num só chunk, c1 (LSN 1–90, `.bin` de 4112 bytes), DURAVEL com 3 cópias (A, B e D), e o manifesto ficou na v1.
   - **Falha de A** (`Stop-Process -Force` às 17:07:29,370): A passou a SUSPEITA 6,5 s depois, sem nenhuma reparação, e a MORTA 10,5 s depois (`MORTA_MS` conta desde o último HB). Na ronda seguinte (+14,6 s) houve `SUBREPLICADO;c1 2/3` e `REPARACAO;c1;selados;C`, e o `ACK` de C chegou 35 ms depois. O manifesto passou a v2, que A, morta, não recebeu.
   - **Mais 5 registos e perda do disco.** `/rajada 5` deu os LSN 91–95, que ficaram no chunk aberto. O líder foi terminado 1,5 s depois e apagou-se tudo exceto `master.key` e `replicas.txt`. A foi relançada, ainda com o manifesto v1.
   - **Arranque:** `MANIFESTO-RECEBIDO` A v1, B/C/D v2; `MANIFESTO-IGNORADO;A;1;antigo;aceite v2 de C`; `MANIFESTO-ACEITE;C;2;1 chunks`; `RECUPERADO;1;90;90`, 14,1 s depois do primeiro manifesto recebido, e próximo LSN 91. Na ronda seguinte, A voltou a contar como cópia de c1, o que deu `EXCESSO;c1 4/3` e `REMOVIDO;c1;A;EXCESSO`, e foi publicada a v3.
   - **`ArquivoCheck`:** 5 LSN em falta (91–95), todos *nunca selados*; 0 selados sem DURAVEL e 0 DURAVEL perdidos; c1 com exatamente 3 cópias, [B, C, D], iguais ao catálogo; 0 ocorrências de texto em claro. É o que o enunciado prevê: perdem-se os 5 registos que só existiam no disco do líder.
   - **Primeira execução** (chunks de 8 KB, 4 chunks): o `kill` do líder demorou cerca de 3 s e, nesse tempo, o chunk 91–95 foi selado e ficou DURAVEL, mas não chegou ao manifesto. A adoção encontrou-o nos inventários, autenticou-o e recuperou-o (`ADOTADO … lsn=91..95`, `RECUPERADO;1;95;95`). Com `-Dtpf.adotar=false` teria sido apagado como desconhecido.
2. **11(b) Colocação** (quotas A 800 KB, B 200 KB, C 400 KB, D 600 KB; `/rajada 400 50` repetida até ao primeiro `SUBREPLICADO`; um ambiente novo para cada α). Como uma réplica deixa de ser candidata quando lhe restam menos de `MARGEM_BYTES` (64 KB) livres, B fica "cheia" aos 67,6 % e C aos 83,4 %. A ocupação foi calculada a partir dos `ACK` do `eventos-lider.txt` até ao instante do primeiro `SUBREPLICADO`, porque a rajada continua depois disso:

   | α | Chunks DURAVEL antes do 1.º `SUBREPLICADO` | LSN | A (800 KB) | B (200 KB) | C (400 KB) | D (600 KB) | Desvio-padrão |
   |---|---|---|---|---|---|---|---|
   | 0 | 44 | 1276 | 42,8 % | 67,6 % | 83,4 % | 58,6 % | 14,7 pontos |
   | 1 | 47 | 1363 | 49,6 % | 67,6 % | 83,4 % | 63,1 % | 12,1 pontos |
   | 2 | 50 | 1450 | 55,2 % | 67,6 % | 83,4 % | 69,1 % | 10,0 pontos |

   Com α = 0 (escolha uniforme), as réplicas pequenas (B e depois C) enchem cedo, e o primeiro chunk com menos de R cópias aparece quando A e D ainda têm muito espaço. Quanto maior o α, mais a escolha pesa o espaço livre: A e D recebem mais cópias, as pequenas enchem mais tarde e o sistema aceita mais 6 chunks (+14 %) antes de deixar de conseguir R cópias. O máximo possível é 52 chunks: B e C só levam 15 e 37 cópias (quota − 64 KB, em chunks de 9232 bytes) e, a partir daí, só sobram A e D, por isso com n chunks é preciso 2n ≥ 3n − 15 − 37. Com α = 2 ficou a 2 chunks desse máximo. A tendência é a mesma da simulação do E2-03 (`ExperienciaColocacao`). Numa só execução por α, as diferenças de 3 chunks dependem também do acaso do *rendezvous*.
3. **11(c) Falha de réplica.** Uma réplica foi terminada (`Stop-Process -Force`) 12 s depois do início de `/rajada 300 100` e relançada 35 s depois. Repetiu-se três vezes, num ambiente novo de cada vez, com A, B e C:

   | Réplica | Registos aceites depois do `kill` | MORTA | 1.ª `REPARACAO` | Último `ACK` (duração) | Chunks reparados | Excesso removido no regresso | `ArquivoCheck` |
   |---|---|---|---|---|---|---|---|
   | A | 126 (0 recusados) | +10,4 s | +11,6 s | +11,7 s (71 ms) | 5 | 5 | 0 perdidos; 11 chunks com exatamente 3 cópias; 0 diferenças |
   | B | 159 (0 recusados) | +9,8 s | +14,1 s | +14,1 s (51 ms) | 5 | 5 | idem |
   | C | 155 (0 recusados) | +9,8 s | +10,0 s | +10,1 s (48 ms) | 4 | 4 | idem |

   A rajada nunca parou: os chunks selados enquanto a réplica estava SUSPEITA ou MORTA foram colocados nas outras três. O tempo até MORTA varia entre 9,8 e 10,4 s porque `MORTA_MS` conta desde o último HB recebido, e não desde o `kill`. O início da reparação varia entre 0,2 e 4,3 s depois de MORTA, conforme o ponto da ronda de 5 s em que a transição acontece. Em todos os casos, o regresso deu `REGRESSO` e as cópias que tinham sido repostas ficaram em excesso, sendo removidas na ronda seguinte. Uma primeira execução com B (8,4 s até MORTA, 3 chunks reparados em 29 ms) deu o mesmo resultado.
4. **11(d) Alteração de R.** Foram feitas duas execuções. Na primeira, a partir de R = 3 e 5 chunks:
   - `config r 2`: 5 × `EXCESSO 3/2` na ronda seguinte (1,7 s);
   - `config r 4`: 5 × `SUBREPLICADO` e todos os `ACK` das reparações em 3,8 s;
   - `config r 3`: 5 × `EXCESSO 4/3` em 0,7 s;
   - o `/estado` mostrou sempre "=R 5" no fim, sem intervenção manual.

   A segunda execução (`/rajada 150 0`, 6 chunks) mediu a convergência desde o comando até ao último efeito (`EXCESSO`, `REMOVIDO`, `REPARACAO` ou `ACK`): 4,1 s para R = 2, 2,3 s para R = 4 e 0,3 s para R = 3. O tempo depende sobretudo do ponto da ronda de 5 s em que o comando chega. Depois entrou a réplica **E, com 10 MB** (as outras têm 8 MB), e fez-se `/rajada 200 0`, o que deu 7 chunks novos (LSN 151–350):
   - E ficou com cópia de 3 dos 7 chunks novos (238–266, 267–295 e 296–324). A escolha dá mais peso a E, que tem mais espaço livre, mas com 7 chunks o acaso do *rendezvous* pesa mais do que essa diferença (numa escolha uniforme seriam 3 em 5, ou 60 %);
   - os 6 chunks anteriores não foram movidos para E: o reconciliador só repõe cópias em falta e remove excessos, não reequilibra. No fim, o `/estado` mostrou E com 3 chunks (27 KB) e A–D com 7 a 10 chunks, "=R 13" e 0 reparações em curso.
5. **11(e) Falha do líder.** O líder foi terminado a meio de `/rajada 300 100`, quando já tinha registado até ao LSN 265. Depois do apagamento, a recuperação total deu `RECUPERADO;1;240;240` e próximo LSN 241, em 14,4 s: 10,1 s à espera de manifestos e 4 s à espera de inventários, ficando o resto (10 `FETCH`) abaixo de 0,3 s. O `ArquivoCheck` classifica os 25 LSN em falta (241–265) como *nunca selados*, ou seja, o chunk aberto. Foram 0 os *selados sem DURAVEL* e 0 os DURAVEL perdidos. 25 é menos do que um chunk (29), como se esperava.
6. **11(e) variante.** Na mesma execução, o `manifesto.bin` de B foi trocado por uma cópia antiga (v2), enquanto A, C e D tinham v16. A recuperação aceitou a v16 e registou `MANIFESTO-IGNORADO;B;2`, sem perda adicional. A versão publicada a seguir foi a v17 > 16, e B aceitou-a.
7. **11(f) Adulteração.** Primeira execução, com o líder a funcionar e `/recuperar 1 95` (um `.bin` apagado em D):
   - **B, 1 byte alterado num `.bin`:** `INTEGRIDADE;2abb…;B;HASH`, 2,4 s depois, no `/recuperar`. A cópia foi contornada, apagada e reposta a partir de `selados/` 2 s depois.
   - **C, dois `.bin` trocados:** um deles deu `INTEGRIDADE;6607…;C;HASH` no `/recuperar`. O outro só foi pedido a D (a réplica mais rápida), por isso a leitura não o detetou. Foi um desafio de posse que o apanhou 59 s depois (`POSSE_FALHOU;33a3…;C;RESPOSTA-ERRADA`), e a cópia foi reposta na ronda seguinte.
   - **D, um `.bin` apagado:** o `/recuperar` não deu por nada (D não tinha sido a primeira escolha para esse chunk). O `INVENTARIO?` dirigido de 60 em 60 s detetou-o 19 s depois (`INVENTARIO_FALTA`), e a cópia foi reposta 5 s depois.
   - O `/recuperar` devolveu os 95 registos, ordenados, a partir de D e B, com "Falhas de integridade: 6607…@C, 2abb…@B". Não houve perda.
   - **Recuperação total depois da adulteração** (execução separada, como no enunciado: `/rajada 300 0`, 11 chunks). Às 17:25:38 alterou-se 1 byte (posição 100) num `.bin` de B, trocaram-se dois `.bin` de C e apagaram-se três chunks de D (`.bin` e `.hdr`). O líder foi terminado 11 s depois, e apagou-se tudo exceto `master.key` e `replicas.txt`:
     - **arranque:** `MANIFESTO-ACEITE;B;2;11 chunks`; nos inventários, 3 × `INVENTARIO_FALTA;…;D`; durante os `FETCH`, `INTEGRIDADE;91aa…;C;HASH` e `REMOVIDO;91aa…;C;INTEGRIDADE`, sendo o chunk lido de outra réplica; `RECUPERADO;1;300;300`, sem nenhum registo perdido;
     - **ronda seguinte (+5 s):** 4 × `REPARACAO`, uma para C e três para D, a partir dos `selados/` reconstruídos;
     - **C, a outra metade da troca (`904f…`):** não foi lida na recuperação, porque o `FETCH` foi para outra réplica. Foi apanhada por um desafio de posse 70 s depois do `RECUPERADO` (`POSSE_FALHOU;904f…;C;RESPOSTA-ERRADA`, `REMOVIDO`) e reposta 5 s depois;
     - **B, 1 byte alterado:** **não foi detetado** nos 2,5 min de observação. A recuperação leu esse chunk de A, e nenhum dos 25 desafios (todos `POSSE_OK`) calhou na cópia de B. O `ArquivoCheck` mostra-a: "Chunks com menos de R cópias: 1 … diferenças face ao catálogo: 1" (o catálogo diz B, A, D, mas o hash em B não bate certo);
     - `ArquivoCheck`: 0 registos perdidos; 0 ocorrências de texto em claro; secção 6 com C (1 `INTEGRIDADE`, 1 `POSSE_FALHOU`) e D (3 `INVENTARIO_FALTA`).

     Uma troca ou uma remoção são sempre apanhadas pelo inventário ou pelo primeiro desafio a essa cópia, porque o desafio cobre 1024 bytes de um ficheiro que é outro (ou que não existe). Já 1 byte alterado só é apanhado se cair dentro do intervalo `[inicio, inicio+comprimento)` do desafio: com `.bin` de 9232 bytes e `DESAFIO_BYTES` = 1024, isso acontece em cerca de 11 % dos desafios a essa cópia. Com 33 cópias e 1 desafio por ronda de 5 s, o tempo esperado de deteção é da ordem de 33 × 5 s / 0,11 ≈ 25 min, e uma leitura (`/recuperar` ou recuperação total) que escolha B apanha-a logo. O protocolo do enunciado (`POSSE?` com `inicio` e `comprimento`) tem esta limitação por desenho. Para encurtar o tempo basta aumentar `DESAFIO_BYTES` (no limite, o ficheiro inteiro) ou fazer mais desafios por ronda, à custa de mais leitura nas réplicas.
8. **Falhas injetadas.**
   - **Falha 1** (`/rajada 200 10`, quotas de 40 KB, `-Dtpf.margemBytes=0`, para a quota ser o limite): o `ArquivoCheck` mostrou 4 `STORE` recusados por `QUOTA` (A 1, B 1, C 2) e desvio-padrão de 10,8 pontos (A/B/C a 90 %, D a 65 %). Sem a falha, nas mesmas condições: 0 recusas e desvio-padrão 0 (todas a 90,2 %). Sem a reserva, o líder escolhe com base no `usados` do último HB, que pode ter até 2 s, e promete à mesma réplica mais espaço do que ela tem. A réplica protege a sua quota com `QUOTA`, e o chunk fica com menos cópias até à reparação.
   - **Falha 2:** cada `STORE` foi recusado por todas as réplicas (`ERRO STORE … com SHA-256 diferente`). O chunk ficou `SUBREPLICADO 0/3 (esgotadas 3 rondas)` e nunca chegou a DURAVEL, e o reconciliador continua a tentar sem sucesso. Ver a questão 4.
   - **Falha 3** (D com `ack-antes`): no primeiro `STORE`, D enviou o `ACK` e terminou. O líder registou `ACK … D` e o chunk ficou DURAVEL com 3 cópias no catálogo, mas só 2 reais. A discrepância durou até D passar a MORTA (8,4 s), seguindo-se `SUBREPLICADO 2/3` e `REPARACAO` para C. Quando D voltou: `REGRESSO` e `INVENTARIO_FALTA` desse chunk.
   - **Falha 4** (C suspensa 14 s com `NtSuspendProcess`, `-Dtpf.mortaMs=20000` para a janela de SUSPEITA ser maior do que uma ronda):
     - sem a falha, C esteve 9 s SUSPEITA sem reparações. Um `POSSE?` enviado a C ficou `POSSE_INCONCLUSIVO` e a cópia manteve-se;
     - com `so-vivas`: 2 × `SUBREPLICADO 2/3` e 2 × `REPARACAO` 3,5 s depois de C passar a SUSPEITA e, quando C voltou, 2 × `EXCESSO 4/3` e 2 × `REMOVIDO`. São 4 transferências inúteis para uma pausa de 14 s.
   - **Falha 5** (o ensaio 6, com B a responder primeiro, `-Dtpf.adotar=false`): `MANIFESTO-ACEITE;B;2;4 chunks (FALHA 5: primeiro recebido)` e `MANIFESTO-IGNORADO …;19;mais recente`. Os 6 chunks posteriores à v2 foram apagados de todas as réplicas como `DESCONHECIDO`, e o resultado foi `RECUPERADO;1;90;90`. O `ArquivoCheck` deu **150 registos duráveis perdidos** (91–240). Para além disso, o próximo LSN voltou a ser 91, o que reutiliza números que já tinham sido usados.
   - **Falha 6:** todos os `.hdr` com `nonce` `AAAAAAAAAAAAAAAA`. O sistema funciona sem diferença visível (cifra, `ACK`, DURAVEL, recuperação), e o `ArquivoCheck` não a deteta. Só não é catastrófica porque cada chunk tem um salt novo e, portanto, uma DEK diferente: o par (chave, nonce) nunca se repete. A segurança fica a depender só do salt. Se a DEK alguma vez se repetisse (por exemplo, por um erro no salt), dois chunks cifrados com a mesma chave e o mesmo nonce revelariam o XOR dos textos em claro e permitiriam forjar tags GCM.

### 13. Tabelas de avaliação

**13.1 Métricas de desempenho** (condições acima: máquina local, chunks de 8 KB)

| Métrica | Valor medido | Notas |
|---|---|---|
| Deteção de uma réplica morta (`kill` → MORTA) | 8,3–10,5 s (11(c): 10,4 / 9,8 / 9,8 s) | limitado por `MORTA_MS` = 10 s desde o último HB |
| Início da reparação depois de MORTA | 0,2–4,3 s | até `RECONCILIACAO_MS` = 5 s (próxima ronda) |
| Duração da reparação (1–5 chunks de 4–9 KB, a partir de `selados/`) | 29–71 ms | da primeira `REPARACAO` ao último `ACK` |
| Remoção do excesso depois de `REGRESSO` | ≤ 1 ronda (≤ 5 s) | 11(a) e 11(c) |
| Convergência de `/config r` (3→2, 2→4, 4→3) | 1,7 s; 3,8 s; 0,7 s (5 chunks) e 4,1 s; 2,3 s; 0,3 s (6 chunks) | até ao último `EXCESSO`/`REMOVIDO`/`ACK`; depende do ponto da ronda |
| `/recuperar 1 95` (5 chunks, 2 cópias corrompidas) | ≈ 2,4 s | inclui 2 `FETCH` a mais por causa da `INTEGRIDADE` |
| Recuperação total, 90 registos / 1 chunk (11(a)) | 14,1 s | 9,9 s de espera de manifestos + 4,2 s de inventários |
| Recuperação total, 240 registos / 10 chunks | 14,4 s | idem; os `FETCH` gastam < 0,3 s |
| Deteção de um `.bin` trocado por desafio de posse | 59 s e 70 s (dois casos) | 1 desafio por ronda: o tempo esperado cresce com chunks × cópias |
| Deteção de 1 byte alterado por desafio de posse | não detetado em 2,5 min (11(f)) | cada desafio só o apanha com probabilidade 1024/9232 ≈ 11 %; ≈ 25 min esperados com 33 cópias |
| Deteção de um `.bin` apagado (sem leitura) | ≤ `INVENTARIO_MS` (60 s); 19 s medido | `INVENTARIO?` dirigido |
| Tamanho do manifesto (5–10 chunks) | 1040 bytes | 1 bloco de `PAD_BYTES` (1024 neste ensaio) + 16 de tag |
| Desvio-padrão da ocupação (rajada 200, quotas de 40 KB) | 0,0 pontos (sem falha) / 10,8 (Falha 1) | |
| Chunks até ao 1.º `SUBREPLICADO` (11(b), quotas 800/200/400/600 KB) | 44 / 47 / 50 com α = 0 / 1 / 2 (máximo possível: 52) | desvio-padrão da ocupação nesse instante: 14,7 / 12,1 / 10,0 pontos |

**13.2 Cenários de falha**

| Cenário | Escritas aceites durante a falha | Menor n.º de cópias de um chunk | Registos perdidos | Quem detetou e quando | Reposição automática |
|---|---|---|---|---|---|
| 11(a) falha de A | todas (0 recusadas) | 2 (de +0 s até ao `ACK` da reparação, +14,7 s) | 0 | heartbeats: SUSPEITA +6,5 s, MORTA +10,5 s; reparação +14,6 s | sim |
| 11(a) perda do disco do líder + A volta com v1 | 0 (líder em baixo) | 3 | 5 (91–95, chunk aberto, nunca selado), como o enunciado prevê | arranque sem `catalogo.txt`: `RECUPERADO;1;90;90` 14,1 s depois; v1 de A ignorada; cópia em excesso de A removida 5 s depois | sim |
| 11(c) A, B ou C terminada durante `/rajada 300 100` (3 repetições) | 126 / 159 / 155 (todas as restantes da rajada; 0 recusadas) | 2 (até +11,7 / +14,1 / +10,1 s) | 0 | heartbeats: MORTA +9,8–10,4 s; reparação +10,0–14,1 s; excesso removido no regresso | sim |
| 11(d) `/config r 2 → 4 → 3` e entrada de E (10 MB) | todas (200 registos depois de E entrar) | 2 (com R = 2) | 0 | reconciliador, na ronda seguinte (0,3–4,1 s) | sim; E recebe 3 de 7 chunks novos e nenhum antigo (sem reequilíbrio) |
| 11(e) líder terminado durante `/rajada 300 100` | 0 (líder em baixo) | 3 | 25 (241–265, chunk aberto) | arranque: `RECUPERADO;1;240;240` em 14,4 s | sim |
| 11(e) variante, manifesto antigo em B | 0 | 3 | 0 adicionais | recuperação total: `MANIFESTO-IGNORADO;B;2` | sim |
| 11(f) B: byte alterado | todas | 2 (2 s) | 0 | `INTEGRIDADE` no `/recuperar`, +2,4 s | sim (+2 s) |
| 11(f) C: dois `.bin` trocados | todas | 1 (um chunk, entre `POSSE_FALHOU` e a reparação, com R = 2 nesse momento) | 0 | `INTEGRIDADE` (+2,4 s) e `POSSE_FALHOU` (+59 s) | sim |
| 11(f) D: `.bin` apagado | todas | 2 | 0 | `INVENTARIO_FALTA` (+19 s) | sim (+5 s) |
| 11(f) completo: B 1 byte, C 2 trocados, D 3 apagados, e depois perda do disco do líder | 0 (líder em baixo) | 2 (4 chunks até à ronda seguinte; 1 em B, de facto, até ao fim) | 0 (`RECUPERADO;1;300;300`) | D: inventário na recuperação; C: `INTEGRIDADE` no `FETCH` e `POSSE_FALHOU` +70 s; B: não detetado em 2,5 min (só o `ArquivoCheck`) | D e C sim (+5 s); B não, até um desafio ou leitura lhe tocar |
| Falha 1 (sem reserva) | todas | 2 (3 chunks < R no fim vs 2 sem a falha) | 0 | réplicas (`QUOTA`, 4×); `ArquivoCheck` secção 3 | parcial: o reconciliador repara quando há espaço |
| Falha 2 (id sobre o claro) | todas (no `registos.log`) | **0** | 0 enquanto o líder viver; tudo o que estiver só no líder se o disco se perder | réplicas (`ERRO STORE … SHA-256 diferente`); `SUBREPLICADO 0/3` | não |
| Falha 3 (`ACK` antes de gravar) | todas | 2 reais (catálogo dizia 3) | 0 | heartbeats (MORTA +8,4 s); `INVENTARIO_FALTA` no regresso | sim |
| Falha 4 (só VIVA contam) | todas | 2 → reparado sem necessidade | 0 | reconciliador, 3,5 s depois de SUSPEITA (falso positivo) | sim, mas com 2 cópias + 2 `DELETE` inúteis |
| Falha 5 (primeiro manifesto) | 0 | 0 (6 chunks apagados) | **150 duráveis** (91–240); os 25 do chunk aberto (241–265) já se tinham perdido no 11(e) | ninguém: o líder aceitou a v2; só o `ArquivoCheck` mostra a perda | não |
| Falha 6 (nonce zero) | todas | 3 | 0 | ninguém (o `ArquivoCheck` não deteta) | — |

## Questões de reflexão

### E2-03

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

### E2-04

**1. Porque é que é o catálogo, e não as réplicas, que torna os dados recuperáveis? O que se perderia se só existissem os chunks?**

Uma réplica guarda blocos opacos com nomes que são hashes. Não sabe que LSN cada bloco contém, nem quais são os chunks do arquivo, nem se tem a versão completa. O catálogo junta essa informação:

- **cobertura:** a lista completa dos chunks, com `lsnDe..lsnAte` de cada um, que diz o que existe e permite saber o que falta (os LSN em falta do `/recuperar`, os chunks sem cópia válida);
- **localização:** onde está cada cópia, para pedir o chunk às réplicas certas sem perguntar a todas;
- **estado:** DURAVEL ou SELADO, e R, que dizem o que reparar ou remover.

Só com os chunks, o líder teria de recolher tudo o que todas as réplicas têm e abrir cada chunk para descobrir as LSN. Não conseguiria distinguir um chunk em falta de um que nunca existiu: uma réplica que tivesse o único exemplar do chunk 30–58 e estivesse desligada deixava simplesmente um buraco que ninguém via. Também não saberia quais as cópias em excesso ou desconhecidas, nem qual é o conjunto atual (uma réplica podia apresentar um chunk antigo que já devia ter sido apagado). Por isso o catálogo é replicado como manifesto: é a "tabela de conteúdos" sem a qual os chunks são só bytes. A adoção de chunks desconhecidos na recuperação total é a exceção que confirma a regra: só é possível porque o líder tem a master key para os abrir, e serve apenas para a pequena janela depois do último manifesto.

**2. Na Figura 4, o que acontece a c1 quando A regressa em t = 62 s com o manifesto v1? Porque é que v1 é ignorado, e o que garante que uma réplica não consegue fazer passar um manifesto falso?**

Enquanto A esteve MORTA, o reconciliador repôs c1 noutra réplica (R cópias sem A). Quando A regressa, envia o `INVENTARIO` com c1. O `onInventario` volta a pôr A no catálogo e c1 fica com R + 1 cópias não MORTA. Na ronda seguinte há `EXCESSO` e `DELETE` da cópia na réplica com menos espaço livre, que pode ser A ou outra (no ensaio 11(a) foi A, a réplica com menos espaço livre nesse momento). O manifesto de A não é usado para nada: A guardou-o e recebe logo um mais recente.

v1 é ignorado em dois sítios. As réplicas só guardam uma versão superior à que têm, por isso as que estiveram presentes têm a v2 (no ensaio 11(a), B, C e D: `MANIFESTO-IGNORADO;A;1;antigo;aceite v2 de C`). Na recuperação total, o líder abre todos os manifestos recebidos e aceita **o de versão mais alta que autentica**. Uma réplica não consegue fazer passar um manifesto falso:

- não tem a master key, logo não consegue produzir texto cifrado com uma tag GCM válida, e qualquer alteração ao `dados`, ao salt, ao nonce ou à versão de chave (que estão no `aad`) faz falhar o GCM;
- o hash (`chunkId`) é verificado antes de decifrar;
- a versão anunciada tem de ser igual à versão escrita dentro do texto cifrado. Sem isto, uma réplica podia pegar no v1 autêntico e anunciá-lo como v99 para ganhar à v3.

O que uma réplica consegue fazer é devolver um manifesto antigo autêntico. Por isso escolhe-se a versão mais alta entre todas as réplicas: basta uma réplica honesta com a versão atual. A Falha 5 mostra o que acontece sem esta regra: 150 registos duráveis perdidos.

**3. Que informação dá o manifesto v3 a uma réplica que o guarda? Justificar com o modelo zero-knowledge.**

Quase nenhuma. A réplica vê:

- o número da versão (quantas vezes o catálogo mudou, e quando);
- o tamanho do texto cifrado, arredondado a múltiplos de `PAD_BYTES` (uma ordem de grandeza do número de chunks);
- o salt, o nonce e o hash, que são aleatórios ou derivados do texto cifrado.

Não vê os LSN, os `chunkId` dos chunks, quais réplicas guardam o quê, nem o estado, porque tudo isso está dentro do texto cifrado com uma DEK derivada da master key, que nunca sai do líder. A réplica nem consegue saber se o manifesto que guarda está correto: só o líder verifica o GCM. É o mesmo modelo dos chunks: as réplicas são armazenamento cego, que guarda, devolve e prova que tem bytes sem saber o que são. A secção 5 do `ArquivoCheck` confirma que nenhum ficheiro das réplicas (incluindo `manifesto.bin`) contém texto dos registos.

**4. Porque é que o `chunkId` é calculado sobre o texto cifrado e não sobre o texto em claro? Relacionar com a Falha 2.**

- **Verificabilidade sem a chave:** a réplica (no `STORE`) e o líder (no `FETCH`, antes de decifrar) só conseguem confirmar que os bytes correspondem ao nome se o nome for o hash desses mesmos bytes. Com o id sobre o claro, a réplica não tem como verificar nada. Na Falha 2, todas as réplicas recusaram todos os `STORE` (`SHA-256 diferente`) e nenhum chunk chegou a DURAVEL. Se a verificação fosse retirada para "funcionar", o líder só detetaria uma cópia trocada depois de decifrar, e o desafio de posse e o `ArquivoCheck` deixavam de poder confirmar o conteúdo pelo nome.
- **Zero-knowledge:** um hash do texto em claro é uma impressão digital do conteúdo. Quem tiver um texto candidato (por exemplo, uma mensagem que suspeita ter sido arquivada, ou o mesmo texto noutra execução) calcula o hash e confirma se está guardado. Também revela quando dois chunks têm conteúdo igual. O hash do texto cifrado não revela nada, porque o texto cifrado depende de um salt e de um nonce aleatórios.
- **Unicidade:** dois chunks iguais cifrados duas vezes dão textos cifrados e ids diferentes, por isso nunca há colisões de nomes entre conteúdos que se repetem.

**5. Mostrar no código onde se constrói o `aad`, onde se verifica o hash antes de decifrar e como `recuperarTudo` escolhe a versão mais alta.**

- **`aad`:** `ChunkCrypto.aad` ([ChunkCrypto.java:96](src/main/java/tpf/ChunkCrypto.java#L96)) = `"tpf-v1"` ‖ `keyVersion` (4 bytes) ‖ `salt` ‖ `nonce`, passado ao GCM em `c.updateAAD(...)` ([ChunkCrypto.java:111](src/main/java/tpf/ChunkCrypto.java#L111)). É o mesmo para chunks e manifestos.
- **Hash antes de decifrar:**
  - chunks, em `Recovery.buscar` ([Recovery.java:127](src/main/java/tpf/Recovery.java#L127)): `sha256Hex(d.dados()).equals(chunkId)`, antes de `s.registos(masterKey)`;
  - manifestos, em `Manifesto.abrir` ([Manifesto.java:51](src/main/java/tpf/Manifesto.java#L51)), antes de `ChunkCrypto.abrir`;
  - o próprio `ChunkCrypto.abrir` também começa pelo hash ([ChunkCrypto.java:69](src/main/java/tpf/ChunkCrypto.java#L69)).
- **Versão mais alta:** em `Recovery.recuperarTudoInterno`, cada manifesto recebido passa por `Manifesto.abrir`, e os que falham ficam `MANIFESTO-INVALIDO` e não entram na escolha. Entre os autênticos, o escolhido é substituído sempre que aparece um com `a.versao() > escolhido.versao()` ([Recovery.java:331](src/main/java/tpf/Recovery.java#L331)); a Falha 5 desliga esta comparação. A versão autenticada é a de dentro do texto cifrado, que tem de ser igual à anunciada ([Manifesto.java:67](src/main/java/tpf/Manifesto.java#L67)). No fim, `reconciler.definirVersaoMinima(maiorAutentica)` ([Recovery.java:347](src/main/java/tpf/Recovery.java#L347)) garante que a próxima versão publicada é superior.

**6. Que inconsistência pode ocorrer se o reconciliador ler o catálogo durante o processamento de um `ACK`? Como foi evitada?**

O processamento de um `ACK` altera várias coisas: acrescenta a réplica às cópias, pode passar o chunk a DURAVEL, reescreve `catalogo.txt` e, no `Replicador`, tira a réplica das pendentes e põe-na nas confirmadas. Sem sincronização, o reconciliador podia:

- ler o conjunto de cópias a meio de um `add` num `LinkedHashSet` (que não é seguro entre threads), obtendo um conjunto corrompido ou uma `ConcurrentModificationException`;
- contar o chunk com 2 cópias quando a terceira já estava a ser confirmada, pô-lo em `SUBREPLICADO` e enviar outro `STORE`, ficando 4 cópias e um `EXCESSO` na ronda seguinte;
- ou o contrário: ver a cópia no catálogo mas o chunk ainda SELADO, ou publicar um manifesto com um catálogo que mistura o antes e o depois.

A solução tem duas camadas. (1) O `Catalog` só se altera e lê em métodos `synchronized`. O `confirmar` faz a alteração inteira (cópia, estado, ficheiro) dentro de um único lock, e as leituras devolvem cópias, por isso o reconciliador vê o estado antes ou depois do `ACK`. (2) O reconciliador salta os chunks com escrita ou reparação em curso (`Replicador.ocupado`, também `synchronized`). Enquanto houver um `STORE` pendente, o chunk não é reparado nem considerado em excesso. Assim, o caso "a cópia está a chegar mas ainda não está no catálogo" não provoca uma reparação duplicada.

**7. Porque é que as cópias de réplicas `SUSPEITA` continuam a contar? Comparar com os resultados da Falha 4.**

SUSPEITA significa só "3 HB em falta" (6 s). Isso acontece com uma pausa do GC, uma máquina sobrecarregada, um portátil que suspende por momentos ou uma falha de rede curta, e na grande maioria desses casos os dados continuam lá. Reparar nessa altura custa uma cópia completa do chunk (rede e espaço noutra réplica) e, quando a réplica volta, uma remoção por excesso. É trabalho deitado fora e, com muitas réplicas instáveis, uma tempestade de reparações que até pode agravar a sobrecarga que provocou a suspeita. Só depois de MORTA (10 s) é que vale a pena pagar esse custo. Até lá, a durabilidade não fica em risco imediato, porque as outras cópias continuam VIVA.

A Falha 4 mostra isto. Com C suspensa 14 s (9 s SUSPEITA), sem a falha não houve nenhuma reparação. Com a falha, houve 2 `REPARACAO` 3,5 s depois de C ficar SUSPEITA e, quando C voltou, 2 `EXCESSO` + 2 `DELETE`. Foram 4 transferências inúteis por uma pausa de 14 s; com mais chunks, seriam muitas mais. Pela mesma razão, um desafio de posse sem resposta enquanto a réplica está SUSPEITA não retira a cópia (`POSSE_INCONCLUSIVO`).

**8. No ensaio 11(e), quantos registos se perderam? Coincidem com os do chunk aberto ou à espera de `ACK`? Relacionar com a janela de durabilidade.**

Perderam-se 25 registos (LSN 241–265). O `ArquivoCheck` classifica-os todos como *nunca selados*: eram o chunk aberto. Não havia nenhum chunk selado à espera de `ACK`, porque os `ACK` locais chegam em milissegundos, e a perda de registos DURAVEL foi 0. A 10 registos/s e com chunks de 29 registos selados por tamanho, o chunk aberto tem no máximo 28 registos (~2,9 s). 25 é coerente com o líder ter caído quase no fim de um chunk.

A janela de durabilidade é o tempo entre o `fsync` no `registos.log` (o utilizador vê o LSN) e o DURAVEL. No pior caso é `SELAGEM_MS` + `ACK_TIMEOUT_MS` ≈ 9 s, com escrita lenta (selagem por tempo) e réplicas que não respondem. Com escrita intensa, é limitada pelo enchimento do chunk. Os registos dessa janela só existem no disco do líder: se esse disco se perde, perdem-se, e isto é esperado. Sem a adoção, a janela crescia até mais 5 s, até o manifesto seguinte incluir o chunk; com a adoção, um chunk DURAVEL nunca se perde.

**9. Porque é que os desafios de posse são pré-calculados pelo líder e não podem ser reutilizados?**

- **Pré-calculados:** o líder não quer guardar todos os chunks para sempre. O `selados/` pode perder-se (recuperação total) ou ser limpo, e a ideia é que as réplicas sejam o armazenamento. Na selagem, o líder ainda tem os bytes e guarda só 8 × (intervalo, nonce, resposta): cerca de 200 bytes por chunk, em vez de dezenas de KB. Para verificar depois uma resposta, não precisa dos bytes. Também não pode pedir os bytes à réplica para calcular a resposta esperada, porque assim estaria a confiar em quem está a testar.
- **Não reutilizáveis:** a resposta é `SHA-256(nonce ‖ bytes)`. Depois de usado, o desafio (intervalo, nonce e resposta) foi visto pela réplica. Uma réplica desonesta podia guardar só as respostas aos desafios que já viu (uns bytes) e apagar o chunk. Se o líder repetisse um desafio, ela respondia certo sem ter os dados. Com desafios novos, nonce aleatório e intervalo aleatório, só uma réplica que tenha de facto os bytes do intervalo consegue responder, e não sabe de antemão qual intervalo vai ser pedido. Por isso cada desafio usado sai de `desafios.txt`. Quando acabam e o líder ainda tem o `.bin` em `selados/`, gera mais.

**10. A recuperação depende de um único líder. Que problema novo surge ao substituí-lo por um conjunto de candidatos que partilhem a master key?**

Passa a haver vários processos que conseguem escrever com autoridade: todos produzem chunks e manifestos que autenticam. Surgem problemas novos:

- **Split-brain:** dois candidatos que se julguem líderes ao mesmo tempo (por uma partição de rede) atribuem os mesmos LSN a registos diferentes e publicam manifestos diferentes com a mesma versão, ou com versões que se cruzam. "Aceitar a versão mais alta que autentica" deixa de chegar: as duas autenticam e podem ser incompatíveis, e a de versão mais alta pode ser a de um líder antigo que continuou a escrever num ramo que vai ser abandonado.
- **É preciso consenso:** eleição com quórum, termos/épocas (por exemplo, Raft) para que um líder deposto não continue a escrever, e a época no manifesto e nos LSN. O manifesto e o `registos.log` passam a ter de ser replicados entre candidatos com maioria antes de se confirmar uma escrita ao utilizador.
- **A master key fica mais exposta:** em vez de uma máquina, há N máquinas que a têm, e basta comprometer uma. Uma réplica comprometida que também seja candidata pode forjar manifestos válidos, e a defesa da questão 2 deixa de funcionar. A revogação ou rotação da chave tem de ser coordenada entre todos.
- **Os desafios de posse e o estado do reconciliador** (pedidos pendentes, DELETE recentes) também têm de ser partilhados ou reconstruídos, senão dois reconciliadores reparam e apagam o mesmo chunk ao mesmo tempo (um remove por excesso a cópia que o outro acabou de criar).

## Limitações conhecidas

- Um ACK que chega depois do fim da ronda (`FORA-DE-TEMPO`) é rejeitado, mesmo que a réplica tenha gravado o chunk. Essa cópia só entra no catálogo no próximo `INVENTARIO` da réplica (espontâneo ou o `INVENTARIO?` dirigido, no máximo a cada `INVENTARIO_MS`).
- O `/recuperar` só verifica a cópia que lê. Uma cópia corrompida noutra réplica só é encontrada por um desafio de posse (um por ronda, ao acaso) ou por uma leitura futura. Com muitos chunks, o tempo médio até à deteção cresce (59 s com 15 cópias no ensaio 11(f)). Um desafio cobre só `DESAFIO_BYTES` do `.bin`, por isso 1 byte alterado só é apanhado em cerca de comprimento/tamanho dos desafios a essa cópia (11 % com chunks de 9 KB): no 11(f), a cópia de B não foi detetada em 2,5 min.
- Um desafio sem resposta numa réplica VIVA retira a cópia do catálogo, mesmo que a réplica só esteja lenta. A reparação cria uma cópia nova, e o excesso é removido quando a cópia antiga volta pelo `INVENTARIO`.
- Depois de uma recuperação total com chunks sem nenhuma cópia válida, esses chunks ficam no catálogo (para não se reutilizarem os seus LSN) e continuam `SUBREPLICADO`. É registado um `ERRO` uma vez por chunk.
- Com a Falha 5, ou com todas as réplicas a devolverem manifestos antigos, os LSN posteriores ao manifesto aceite podem voltar a ser atribuídos a registos novos. Não há forma de o líder saber que já foram usados.
- A recuperação total espera sempre `ESPERA_MANIFESTO_MS` (mais `ACK_TIMEOUT_MS` pelos inventários), mesmo que todas as réplicas já tenham respondido.
- Os ensaios foram feitos em Windows, com `Stop-Process` e `NtSuspendProcess` no lugar de `kill -9` e `kill -STOP`/`-CONT`.
- Os tokens expirados ou usados ficam em memória até o líder reiniciar.
- O `registos.log` cresce sem limite. Não há compactação nem rotação, porque o enunciado não as pede.
