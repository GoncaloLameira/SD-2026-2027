// Recuperação de dados a partir das réplicas.
//
// recuperar(lsnDe, lsnAte)  recuperação parcial (/recuperar): o líder está a funcionar.
//                           Lê só das réplicas: nunca lê selados/ nem registos.log.
// recuperarTudo()           recuperação total: o disco do líder perdeu-se e o líder
//                           arranca só com master.key e replicas.txt.
//
// pedirChunk(chunkId): pede o chunk às réplicas não MORTA que o têm, pela ordem do
// tempo de resposta estimado (HeartbeatMonitor). Para cada DATA:
//   1. SHA-256(dados) = chunkId, ANTES de decifrar;
//   2. ChunkCrypto.abrir: versão de chave, aad e tag GCM;
//   3. Chunk.ler: registos.
// Se 1 ou 2/3 falharem: INTEGRIDADE;<chunkId>;<replica>, a cópia é retirada do catálogo
// e apagada (o reconciliador repõe-na) e tenta-se a réplica seguinte. Se a réplica
// não responder em ACK_TIMEOUT_MS, tenta-se a seguinte sem registar INTEGRIDADE.

package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class Recovery {

    /** Resultado de pedir um chunk: sealed == null se nenhuma cópia foi válida. */
    public record Obtido(Sealed sealed, String replica, List<Registo> registos, List<String> falhasIntegridade) {
    }

    /** Resultado do /recuperar. */
    public record Resultado(List<Registo> registos, Set<String> replicasUsadas,
                            List<String> integridade, List<String> emFalta) {
    }

    private record Recebido(String replica, Wire.Manifesto manifesto) {
    }

    private final Catalog catalogo;
    private final ReplicaRegistry registry;
    private final Replicador.Publicador publicador;
    private final Pedidos pedidos;
    private final Reconciler reconciler;
    private final Desafios desafios;
    private final byte[] masterKey;
    private final Path pastaSelados;
    private final Path ficheiroRegistos;

    // Estado da recuperação total (acedido pelas threads do hub e pela thread principal).
    private volatile boolean emCurso = false;
    private volatile boolean recolherManifestos = false;
    private volatile String pedidoManifesto;
    private final Map<String, Recebido> manifestos = new LinkedHashMap<>(); // ordem de chegada
    private final Map<String, List<String>> inventarios = new LinkedHashMap<>();

    public Recovery(Catalog catalogo, ReplicaRegistry registry, Replicador.Publicador publicador,
                    Pedidos pedidos, Reconciler reconciler, Desafios desafios, byte[] masterKey,
                    Path pastaSelados, Path ficheiroRegistos) {
        this.catalogo = catalogo;
        this.registry = registry;
        this.publicador = publicador;
        this.pedidos = pedidos;
        this.reconciler = reconciler;
        this.desafios = desafios;
        this.masterKey = masterKey;
        this.pastaSelados = pastaSelados;
        this.ficheiroRegistos = ficheiroRegistos;
    }

    // ================================================================
    // Obter um chunk das réplicas
    // ================================================================

    /** Réplicas não MORTA que têm o chunk no catálogo, mais rápida primeiro. */
    public List<String> candidatos(String chunkId, boolean soVivas) {
        Set<String> s = new LinkedHashSet<>();
        for (String r : catalogo.copias(chunkId)) {
            if (soVivas ? registry.viva(r) : registry.naoMorta(r)) {
                s.add(r);
            }
        }
        return registry.ordenarPorResposta(s);
    }

    /** Pede, verifica (hash antes de decifrar) e decifra um chunk. */
    public Obtido pedirChunk(String chunkId) {
        return buscar(chunkId, true, candidatos(chunkId, false));
    }

    /**
     * Pede o chunk às réplicas indicadas, por ordem, até obter uma cópia válida.
     * Com decifrar = false só verifica o hash (é o caso da reparação, que apenas reenvia bytes).
     */
    public Obtido buscar(String chunkId, boolean decifrar, List<String> replicas) {
        List<String> falhas = new ArrayList<>();
        for (String rep : replicas) {
            String pedido = pedidos.novo();
            CompletableFuture<Wire.Data> f = pedidos.esperar(pedido, rep);
            long t0 = System.nanoTime();
            publicador.publish(Wire.topicoReplica(rep), new Wire.Fetch(pedido, chunkId).encode());
            Wire.Data d;
            try {
                d = f.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            } catch (TimeoutException | ExecutionException | CancellationException e) {
                pedidos.cancelar(pedido);
                Eventos.registar("FETCH-SEM-RESPOSTA " + chunkId + ";" + rep);
                continue;
            } catch (InterruptedException e) {
                pedidos.cancelar(pedido);
                Thread.currentThread().interrupt();
                break;
            }
            registry.registarResposta(rep, (System.nanoTime() - t0) / 1_000_000);

            // 1. Integridade: o hash é verificado ANTES de decifrar.
            if (!d.chunkId().equals(chunkId) || !ChunkCrypto.sha256Hex(d.dados()).equals(chunkId)) {
                integridade(chunkId, rep, "HASH", d.dados().length);
                falhas.add(rep);
                continue;
            }
            Sealed s = new Sealed(chunkId, d.versaoChave(), d.salt(), d.nonce(), d.dados());
            List<Registo> regs = null;
            if (decifrar) {
                // 2. Autenticidade (versão de chave, aad, tag GCM) e 3. formato.
                try {
                    regs = s.registos(masterKey);
                } catch (ChunkCrypto.ChunkInvalidoException | IllegalArgumentException e) {
                    integridade(chunkId, rep, e.getMessage(), d.dados().length);
                    falhas.add(rep);
                    continue;
                }
            }
            return new Obtido(s, rep, regs, falhas);
        }
        return new Obtido(null, null, null, falhas);
    }

    private void integridade(String chunkId, String replica, String motivo, long tamanho) {
        Eventos.registar("INTEGRIDADE " + chunkId + ";" + replica + ";" + motivo);
        // A cópia não serve: sai do catálogo e é apagada; o reconciliador repõe-na.
        reconciler.apagar(replica, chunkId, tamanho, "INTEGRIDADE");
    }

    // ================================================================
    // Recuperação parcial
    // ================================================================

    public List<Registo> recuperar(long lsnDe, long lsnAte) {
        return recuperarDetalhado(lsnDe, lsnAte).registos();
    }

    public Resultado recuperarDetalhado(long lsnDe, long lsnAte) {
        TreeMap<Long, Registo> regs = new TreeMap<>();
        Set<String> usadas = new LinkedHashSet<>();
        List<String> integ = new ArrayList<>();
        List<String> emFalta = new ArrayList<>();

        List<Catalog.EntradaCatalogo> chunks = catalogo.chunksEntre(lsnDe, lsnAte);
        for (Catalog.EntradaCatalogo e : chunks) {
            Obtido o = pedirChunk(e.chunkId);
            for (String r : o.falhasIntegridade()) {
                integ.add(e.chunkId.substring(0, 12) + "@" + r);
            }
            if (o.sealed() == null) {
                long a = Math.max(e.lsnDe, lsnDe);
                long b = Math.min(e.lsnAte, lsnAte);
                Eventos.registar("ERRO recuperar: nenhuma cópia válida de " + e.chunkId
                        + " (lsn " + a + ".." + b + ")");
                emFalta.add(a + "-" + b + " (sem cópia válida)");
                continue;
            }
            usadas.add(o.replica());
            for (Registo r : o.registos()) {
                if (r.lsn() >= lsnDe && r.lsn() <= lsnAte) {
                    regs.put(r.lsn(), r);
                }
            }
        }
        // LSN pedidos que não estão em nenhum chunk replicado (chunk aberto ou ainda sem ACK).
        long maior = catalogo.maiorLsn();
        if (lsnAte > maior) {
            long a = Math.max(lsnDe, maior + 1);
            emFalta.add(a + "-" + lsnAte + " (ainda não selados/replicados ou inexistentes)");
        }
        Eventos.registar("RECUPERAR " + lsnDe + ".." + lsnAte + " -> " + regs.size() + " registos de "
                + chunks.size() + " chunks; réplicas " + usadas + "; integridade " + integ.size());
        return new Resultado(new ArrayList<>(regs.values()), usadas, integ, emFalta);
    }

    /** Resumo para o utilizador: quantos registos, réplicas usadas, integridade e LSN em falta. */
    public static String resumo(long de, long ate, Resultado res) {
        StringBuilder sb = new StringBuilder();
        sb.append("Recuperados ").append(res.registos().size()).append(" registos (LSN ")
                .append(de).append("–").append(ate).append(") a partir das réplicas ")
                .append(res.replicasUsadas().isEmpty() ? "(nenhuma)" : String.join(", ", res.replicasUsadas()))
                .append(".");
        if (!res.integridade().isEmpty()) {
            sb.append("\nFalhas de integridade (cópia contornada e reposta): ")
                    .append(String.join(", ", res.integridade()));
        }
        if (!res.emFalta().isEmpty()) {
            sb.append("\nLSN em falta: ").append(String.join("; ", res.emFalta()));
        }
        return sb.toString();
    }

    /** Uma linha por registo: lsn | instante | autor | #canal | texto. */
    public static String linhas(Resultado res) {
        StringBuilder sb = new StringBuilder();
        for (Registo r : res.registos()) {
            sb.append(r.lsn()).append(" | ").append(java.time.Instant.ofEpochMilli(r.instante()))
                    .append(" | ").append(r.autor()).append(" | #").append(r.canal())
                    .append(" | ").append(r.texto().replace('\n', ' ')).append('\n');
        }
        return sb.toString();
    }

    // ================================================================
    // Recuperação total
    // ================================================================

    public boolean emCurso() {
        return emCurso;
    }

    /** MANIFESTO recebido de uma réplica (resposta ao MANIFESTO?). */
    public void onManifesto(String replica, Wire.Manifesto m) {
        synchronized (manifestos) {
            if (!recolherManifestos) {
                return; // fora da janela de recolha: descartado
            }
            if (manifestos.putIfAbsent(replica, new Recebido(replica, m)) == null) {
                Eventos.registar("MANIFESTO-RECEBIDO " + replica + ";" + m.versao());
            }
        }
    }

    /** INVENTARIO recebido durante a recuperação total: guardado para depois do catálogo. */
    public void guardarInventario(String replica, List<String> chunkIds) {
        synchronized (inventarios) {
            inventarios.put(replica, List.copyOf(chunkIds));
        }
        // Um INVENTARIO espontâneo indica uma réplica acabada de ligar (e já subscrita em
        // tpf-ctl): volta a perguntar pelo manifesto, para ela também responder.
        if (recolherManifestos) {
            publicador.publish(Wire.TOPICO_CTL, new Wire.PedidoManifesto(pedidoManifesto).encode());
        }
    }

    /**
     * Recuperação total. Chamada no arranque quando master.key existe e catalogo.txt não.
     * As réplicas de replicas.txt ligam-se ao hub (que já arrancou) com a autenticação do E2-03.
     */
    public void recuperarTudo() throws IOException, InterruptedException {
        emCurso = true;
        try {
            recuperarTudoInterno();
        } finally {
            emCurso = false;
            // Inventários que chegaram depois do passo 4 seguem o caminho normal.
            Map<String, List<String>> resto;
            synchronized (inventarios) {
                resto = new LinkedHashMap<>(inventarios);
                inventarios.clear();
            }
            resto.forEach(reconciler::onInventario);
        }
    }

    private void recuperarTudoInterno() throws IOException, InterruptedException {
        Eventos.registar("RECUPERACAO inicio: master.key sem catalogo.txt; a pedir manifestos às réplicas");

        // 2. MANIFESTO? em tpf-ctl e recolha durante ESPERA_MANIFESTO_MS.
        pedidoManifesto = pedidos.novo();
        recolherManifestos = true;
        publicador.publish(Wire.TOPICO_CTL, new Wire.PedidoManifesto(pedidoManifesto).encode());
        long inicio = System.currentTimeMillis();
        long fimMinimo = inicio + Wire.ESPERA_MANIFESTO_MS;
        // Se ainda não chegou nenhum, espera-se mais um pouco: as réplicas podem estar
        // no backoff de religação (até BACKOFF_MAX_MS) desde que o líder caiu.
        long fimMaximo = fimMinimo + Wire.BACKOFF_MAX_MS;
        while (true) {
            long agora = System.currentTimeMillis();
            int n;
            synchronized (manifestos) {
                n = manifestos.size();
            }
            if (agora >= fimMaximo || (agora >= fimMinimo && n > 0)) {
                break;
            }
            Thread.sleep(200);
        }
        List<Recebido> recebidos;
        synchronized (manifestos) {
            recolherManifestos = false;
            recebidos = new ArrayList<>(manifestos.values());
        }

        // 3. Abrir cada manifesto (hash antes de decifrar, GCM, versão cifrada = anunciada).
        Manifesto.Aberto escolhido = null;
        String deQuem = null;
        long maiorAutentica = 0;
        List<Recebido> autenticos = new ArrayList<>();
        List<Manifesto.Aberto> abertos = new ArrayList<>();
        for (Recebido r : recebidos) {
            try {
                Manifesto.Aberto a = Manifesto.abrir(masterKey, r.manifesto());
                autenticos.add(r);
                abertos.add(a);
                maiorAutentica = Math.max(maiorAutentica, a.versao());
            } catch (RuntimeException e) {
                Eventos.registar("MANIFESTO-INVALIDO " + r.replica() + ";" + r.manifesto().versao()
                        + ";" + e.getMessage());
            }
        }
        for (int i = 0; i < abertos.size(); i++) {
            Manifesto.Aberto a = abertos.get(i);
            boolean melhor = escolhido == null
                    || (!Wire.falha("primeiro-manifesto") && a.versao() > escolhido.versao());
            if (melhor) {
                escolhido = a;
                deQuem = autenticos.get(i).replica();
            }
        }
        for (int i = 0; i < abertos.size(); i++) {
            String rep = autenticos.get(i).replica();
            // Só se assinalam as versões diferentes da escolhida (as iguais são cópias do mesmo).
            if (abertos.get(i).versao() != escolhido.versao()) {
                Eventos.registar("MANIFESTO-IGNORADO " + rep + ";" + abertos.get(i).versao()
                        + (abertos.get(i).versao() < escolhido.versao() ? ";antigo" : ";mais recente, ignorado (FALHA 5)")
                        + ";aceite v" + escolhido.versao() + " de " + deQuem);
            }
        }
        // A próxima versão publicada tem de ser superior à mais alta recuperada.
        reconciler.definirVersaoMinima(maiorAutentica);

        // 4. Reconstruir o catálogo e incorporar os inventários.
        if (escolhido != null) {
            catalogo.deManifesto(escolhido.catalogo());
            Eventos.registar("MANIFESTO-ACEITE " + deQuem + ";" + escolhido.versao() + ";"
                    + catalogo.tamanho() + " chunks"
                    + (Wire.falha("primeiro-manifesto") ? " (FALHA 5: primeiro recebido)" : ""));
        } else {
            Eventos.registar("ERRO RECUPERACAO: nenhum manifesto autêntico recebido ("
                    + recebidos.size() + " recebidos)");
        }
        publicador.publish(Wire.TOPICO_CTL, new Wire.PedidoInventario(pedidos.novo()).encode());
        Thread.sleep(Wire.ACK_TIMEOUT_MS);
        Map<String, List<String>> invs;
        synchronized (inventarios) {
            invs = new LinkedHashMap<>(inventarios);
            inventarios.clear();
        }
        if (Wire.ADOTAR_DESCONHECIDOS) {
            adotarDesconhecidos(invs);
        }
        emCurso = false; // a partir daqui os INVENTARIO seguem o caminho normal
        invs.forEach(reconciler::onInventario);

        if (catalogo.tamanho() == 0) {
            // Nada a recuperar: não se toca no registos.log que exista.
            catalogo.gravarAtomico();
            Eventos.registar("RECUPERACAO sem chunks para recuperar");
            return;
        }

        // 5. Obter todos os chunks do catálogo.
        List<Catalog.EntradaCatalogo> todas = catalogo.entradas();
        todas.sort((x, y) -> Long.compare(x.lsnDe, y.lsnDe));
        TreeMap<Long, Registo> registos = new TreeMap<>();
        Files.createDirectories(pastaSelados);
        int perdidos = 0;
        for (Catalog.EntradaCatalogo e : todas) {
            Obtido o = pedirChunk(e.chunkId);
            if (o.sealed() == null) {
                perdidos++;
                Eventos.registar("ERRO RECUPERACAO chunk " + e.chunkId + " sem cópia válida: lsn "
                        + e.lsnDe + ".." + e.lsnAte + " perdidos");
                continue;
            }
            for (Registo r : o.registos()) {
                registos.put(r.lsn(), r);
            }
            // O líder volta a ter os bytes em selados/: as reparações seguintes não precisam de FETCH.
            o.sealed().gravar(pastaSelados);
            if (!desafios.temDesafios(e.chunkId)) {
                desafios.gerar(e.chunkId, o.sealed().cifrado());
            }
        }

        // 6. Reescrever registos.log e catalogo.txt de forma atómica.
        if (Files.exists(ficheiroRegistos)) {
            Path copia = ficheiroRegistos.resolveSibling(ficheiroRegistos.getFileName() + ".antes-recuperacao");
            Files.copy(ficheiroRegistos, copia, StandardCopyOption.REPLACE_EXISTING);
        }
        StringBuilder sb = new StringBuilder();
        for (Registo r : registos.values()) {
            sb.append(r.linha()).append('\n');
        }
        Ficheiros.escreverAtomico(ficheiroRegistos, sb.toString().getBytes(StandardCharsets.UTF_8));
        catalogo.gravarAtomico();

        // 7. RECUPERADO;<lsnDe>;<lsnAte>;<nRegistos>
        long de = registos.isEmpty() ? 0 : registos.firstKey();
        long ate = registos.isEmpty() ? 0 : registos.lastKey();
        Eventos.registar("RECUPERADO " + de + ";" + ate + ";" + registos.size()
                + (perdidos > 0 ? " (" + perdidos + " chunks sem cópia válida)" : ""));
    }

    /**
     * Chunks que as réplicas têm mas que o manifesto não conhece (selados depois da última
     * versão publicada). Em vez de os apagar logo, o líder pede-os e abre-os: se autenticarem
     * com a master key, foram criados por este arquivo e entram no catálogo com o intervalo
     * de LSN que contêm. Os que não autenticam continuam desconhecidos e o onInventario apaga-os.
     */
    private void adotarDesconhecidos(Map<String, List<String>> invs) {
        Map<String, Set<String>> quem = new TreeMap<>();
        invs.forEach((rep, ids) -> {
            for (String id : ids) {
                if (Wire.chunkIdValido(id) && !catalogo.contem(id)) {
                    quem.computeIfAbsent(id, k -> new LinkedHashSet<>()).add(rep);
                }
            }
        });
        for (Map.Entry<String, Set<String>> q : quem.entrySet()) {
            String id = q.getKey();
            List<String> reps = registry.ordenarPorResposta(q.getValue());
            Obtido o = buscarSemApagar(id, reps);
            if (o == null || o.registos().isEmpty()) {
                continue;
            }
            List<Registo> rs = o.registos();
            catalogo.adicionar(new Catalog.EntradaCatalogo(id, rs.get(0).lsn(),
                    rs.get(rs.size() - 1).lsn(), o.sealed().cifrado().length));
            Eventos.registar("ADOTADO " + id + " lsn=" + rs.get(0).lsn() + ".." + rs.get(rs.size() - 1).lsn()
                    + " (posterior ao manifesto, autenticado pela master key)");
        }
    }

    /** Como buscar(), mas sem INTEGRIDADE/DELETE (o chunk ainda não está no catálogo). */
    private Obtido buscarSemApagar(String chunkId, List<String> reps) {
        for (String rep : reps) {
            String pedido = pedidos.novo();
            CompletableFuture<Wire.Data> f = pedidos.esperar(pedido, rep);
            publicador.publish(Wire.topicoReplica(rep), new Wire.Fetch(pedido, chunkId).encode());
            try {
                Wire.Data d = f.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                if (!ChunkCrypto.sha256Hex(d.dados()).equals(chunkId)) {
                    continue;
                }
                Sealed s = new Sealed(chunkId, d.versaoChave(), d.salt(), d.nonce(), d.dados());
                return new Obtido(s, rep, s.registos(masterKey), List.of());
            } catch (TimeoutException | ExecutionException | CancellationException e) {
                pedidos.cancelar(pedido);
            } catch (InterruptedException e) {
                pedidos.cancelar(pedido);
                Thread.currentThread().interrupt();
                return null;
            } catch (RuntimeException e) {
                // não autentica: não é deste arquivo
            }
        }
        return null;
    }
}
