// Reconciliador: mantém as R cópias de cada chunk ao longo do tempo.
//
// ronda() corre a cada RECONCILIACAO_MS num ScheduledExecutorService próprio
// (uma thread, "tpf-reconciliador"), e faz por esta ordem:
//   0. pedirInventarios()       INVENTARIO? dirigido às réplicas VIVA sem inventário recente
//   1. repararSubreplicados()   cópias em falta (réplica MORTA, POSSE_FALHOU, INTEGRIDADE, R aumentou)
//   2. removerExcesso()         cópias a mais (réplica regressou, R diminuiu)
//   3. desafiarPosse()          um POSSE? por ronda
//   4. publicarManifesto()      se o catálogo mudou ou passaram MANIFESTO_MS
//
// onInventario(replica, chunkIds) é chamado pelas threads do hub em cada INVENTARIO.
//
// Concorrência: o reconciliador nunca segura um lock enquanto espera por uma réplica.
// Lê o catálogo através de métodos synchronized que devolvem cópias e altera-o com
// métodos synchronized que fazem a alteração completa (e a escrita do ficheiro) de uma vez.
// Os chunks com uma escrita ou reparação em curso (Replicador.ocupado) são saltados.

package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class Reconciler {

    /** Intervalo máximo sem INVENTARIO de uma réplica VIVA antes de lho pedir (escolha do grupo). */
    public static final long INVENTARIO_MS = Long.parseLong(
            System.getProperty("tpf.inventario", "60000"));
    /** Tempo durante o qual um DELETE enviado impede que um INVENTARIO volte a pôr a cópia no catálogo. */
    private static final long APAGADO_MS = 4 * Wire.ACK_TIMEOUT_MS;

    private final Catalog catalogo;
    private final ReplicaRegistry registry;
    private final Replicador replicador;
    private final Replicador.Publicador publicador;
    private final Pedidos pedidos;
    private final Desafios desafios;
    private final byte[] masterKey;
    private final Path pastaSelados;
    private volatile Recovery recovery;

    private final ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "tpf-reconciliador");
        t.setDaemon(true);
        return t;
    });
    private final Random random = new SecureRandom();

    // "replica|chunkId" -> instante do DELETE
    private final Map<String, Long> apagados = new ConcurrentHashMap<>();
    // replica -> instante do último INVENTARIO recebido / pedido
    private final Map<String, Long> ultimoInventario = new ConcurrentHashMap<>();
    // avisos já registados (para não repetir o mesmo evento em todas as rondas)
    private final Set<String> subreplicadosAvisados = ConcurrentHashMap.newKeySet();
    private final Set<String> semOrigemAvisados = ConcurrentHashMap.newKeySet();

    // Manifesto (só alterado na thread do reconciliador, ou antes de esta arrancar)
    private long versaoManifesto;
    private long geracaoPublicada = -1;
    private long instantePublicacao = 0;
    private volatile Wire.Manifesto ultimoManifesto;
    private final Map<String, Long> manifestoEnviadoEm = new ConcurrentHashMap<>();

    public Reconciler(Catalog catalogo, ReplicaRegistry registry, Replicador replicador,
                      Replicador.Publicador publicador, Pedidos pedidos, Desafios desafios,
                      byte[] masterKey, Path pastaSelados) {
        this.catalogo = catalogo;
        this.registry = registry;
        this.replicador = replicador;
        this.publicador = publicador;
        this.pedidos = pedidos;
        this.desafios = desafios;
        this.masterKey = masterKey;
        this.pastaSelados = pastaSelados;
        this.versaoManifesto = lerVersao();
    }

    public void setRecovery(Recovery recovery) {
        this.recovery = recovery;
    }

    public void iniciar() {
        exec.scheduleWithFixedDelay(this::ronda, Wire.RECONCILIACAO_MS, Wire.RECONCILIACAO_MS,
                TimeUnit.MILLISECONDS);
        Eventos.registar("RECONCILIADOR a cada " + Wire.RECONCILIACAO_MS + " ms (R=" + Wire.R
                + ", manifesto a cada " + Wire.MANIFESTO_MS + " ms ou quando o catálogo muda)");
    }

    public void parar() {
        exec.shutdownNow();
    }

    /** Uma ronda completa. Cada passo é isolado: um erro num não impede os seguintes. */
    public void ronda() {
        passo("inventarios", this::pedirInventarios);
        passo("reparar", this::repararSubreplicados);
        passo("excesso", this::removerExcesso);
        passo("posse", this::desafiarPosse);
        passo("manifesto", this::publicarManifesto);
    }

    private static void passo(String nome, Runnable r) {
        try {
            r.run();
        } catch (RuntimeException e) {
            Eventos.registar("ERRO reconciliador (" + nome + "): " + e);
        }
    }

    // ================================================================
    // 0. Inventários dirigidos
    // ================================================================

    private void pedirInventarios() {
        long agora = System.currentTimeMillis();
        for (String r : registry.vivas()) {
            Long ultimo = ultimoInventario.get(r);
            if (ultimo == null || agora - ultimo >= INVENTARIO_MS) {
                ultimoInventario.put(r, agora); // não repetir o pedido na ronda seguinte
                publicador.publish(Wire.topicoReplica(r), new Wire.PedidoInventario(pedidos.novo()).encode());
            }
        }
    }

    // ================================================================
    // 1. Subreplicados
    // ================================================================

    private record Falta(Catalog.EntradaCatalogo entrada, int copias) {
    }

    void repararSubreplicados() {
        int r = Wire.R;
        PriorityQueue<Falta> fila = new PriorityQueue<>(
                Comparator.comparingInt(Falta::copias).thenComparingLong(f -> f.entrada().lsnDe));
        for (Catalog.EntradaCatalogo e : catalogo.entradas()) {
            if (replicador.ocupado(e.chunkId)) {
                continue;
            }
            int n = catalogo.copiasNaoMortas(e.chunkId, registry).size();
            if (n < r) {
                if (subreplicadosAvisados.add(e.chunkId)) {
                    Eventos.registar("SUBREPLICADO " + e.chunkId + " " + n + "/" + r);
                }
                fila.add(new Falta(e, n));
            } else {
                subreplicadosAvisados.remove(e.chunkId);
                semOrigemAvisados.remove(e.chunkId);
            }
        }
        int feitas = 0;
        while (!fila.isEmpty() && feitas < Wire.REPARACOES_POR_RONDA) {
            if (reparar(fila.poll(), r)) {
                feitas++;
            }
        }
    }

    private boolean reparar(Falta f, int r) {
        Catalog.EntradaCatalogo e = f.entrada();
        // Excluem-se todas as réplicas que já têm o chunk no catálogo (mesmo MORTA).
        Set<String> excluir = new HashSet<>(catalogo.copias(e.chunkId));
        List<String> destinos = registry.reserveAndChoose(e.chunkId, e.tamanho, r - f.copias(), excluir);
        if (destinos.isEmpty()) {
            return false; // não há réplicas com espaço: continua SUBREPLICADO
        }
        Origem o = bytesParaReparacao(e.chunkId);
        if (o == null) {
            for (String d : destinos) {
                registry.libertar(d, e.tamanho);
            }
            if (semOrigemAvisados.add(e.chunkId)) {
                Eventos.registar("ERRO reparação de " + e.chunkId + " sem cópia válida (lsn "
                        + e.lsnDe + ".." + e.lsnAte + ")");
            }
            return false;
        }
        String store = "STORE;" + e.chunkId + ";"
                + Base64.getEncoder().encodeToString(o.hdr()) + ";"
                + Base64.getEncoder().encodeToString(o.bin());
        boolean algum = false;
        for (String d : destinos) {
            if (replicador.enviarReparacao(e.chunkId, e.tamanho, store, d)) {
                Eventos.registar("REPARACAO " + e.chunkId + ";" + o.origem() + ";" + d);
                algum = true;
            } else {
                registry.libertar(d, e.tamanho);
            }
        }
        return algum;
    }

    private record Origem(byte[] hdr, byte[] bin, String origem) {
    }

    /**
     * Bytes para reenviar: primeiro selados/ do líder; se lá não estiverem (ou estiverem
     * corrompidos), FETCH a uma réplica viva, com o hash verificado antes de reenviar.
     */
    private Origem bytesParaReparacao(String chunkId) {
        Path bin = pastaSelados.resolve(chunkId + ".bin");
        Path hdr = pastaSelados.resolve(chunkId + ".hdr");
        if (Files.exists(bin) && Files.exists(hdr)) {
            try {
                byte[] b = Files.readAllBytes(bin);
                if (ChunkCrypto.sha256Hex(b).equals(chunkId)) {
                    return new Origem(Files.readAllBytes(hdr), b, "selados");
                }
                Eventos.registar("ERRO selados/" + chunkId + ".bin com hash diferente; a pedir a uma réplica");
            } catch (IOException ex) {
                Eventos.registar("ERRO a ler selados/" + chunkId + ": " + ex.getMessage());
            }
        }
        Recovery rec = recovery;
        if (rec == null) {
            return null;
        }
        Recovery.Obtido ob = rec.buscar(chunkId, false, rec.candidatos(chunkId, true));
        if (ob.sealed() == null) {
            return null;
        }
        return new Origem(ob.sealed().hdr().getBytes(StandardCharsets.UTF_8), ob.sealed().cifrado(),
                ob.replica());
    }

    // ================================================================
    // 2. Excesso
    // ================================================================

    void removerExcesso() {
        int r = Wire.R;
        for (Catalog.EntradaCatalogo e : catalogo.entradas()) {
            if (replicador.ocupado(e.chunkId)) {
                continue;
            }
            Set<String> naoMortas = catalogo.copiasNaoMortas(e.chunkId, registry);
            if (naoMortas.size() <= r) {
                continue;
            }
            Eventos.registar("EXCESSO " + e.chunkId + " " + naoMortas.size() + "/" + r);
            // Só se apaga em réplicas VIVA (uma SUSPEITA pode não receber o DELETE);
            // primeiro as que têm menos espaço livre.
            List<String> candidatas = new ArrayList<>();
            for (String id : naoMortas) {
                if (registry.viva(id)) {
                    candidatas.add(id);
                }
            }
            candidatas.sort(Comparator.comparingLong(registry::livre).thenComparing(id -> id));
            int remover = naoMortas.size() - r;
            for (int i = 0; i < remover && i < candidatas.size(); i++) {
                apagar(candidatas.get(i), e.chunkId, e.tamanho, "EXCESSO");
            }
        }
    }

    /** Retira a cópia do catálogo e envia DELETE à réplica. */
    public void apagar(String replica, String chunkId, long tamanho, String motivo) {
        apagados.put(replica + "|" + chunkId, System.currentTimeMillis());
        catalogo.removerReplica(chunkId, replica);
        publicador.publish(Wire.topicoReplica(replica), new Wire.Delete(chunkId).encode());
        if (tamanho > 0) {
            registry.descontar(replica, tamanho);
        }
        Eventos.registar("REMOVIDO " + chunkId + ";" + replica + ";" + motivo);
    }

    private boolean apagadoRecentemente(String replica, String chunkId) {
        Long t = apagados.get(replica + "|" + chunkId);
        if (t == null) {
            return false;
        }
        if (System.currentTimeMillis() - t > APAGADO_MS) {
            apagados.remove(replica + "|" + chunkId);
            return false;
        }
        return true;
    }

    // ================================================================
    // 3. Desafios de posse
    // ================================================================

    void desafiarPosse() {
        List<Catalog.EntradaCatalogo> es = catalogo.entradas();
        Collections.shuffle(es, random);
        for (Catalog.EntradaCatalogo e : es) {
            if (replicador.ocupado(e.chunkId)) {
                continue;
            }
            List<String> vivas = new ArrayList<>();
            for (String id : e.replicas()) {
                if (registry.viva(id)) {
                    vivas.add(id);
                }
            }
            if (vivas.isEmpty()) {
                continue;
            }
            Desafios.Desafio d = desafios.usar(e.chunkId);
            if (d == null) {
                d = regenerar(e.chunkId);
                if (d == null) {
                    continue; // sem desafios e sem os bytes para gerar mais
                }
            }
            String replica = vivas.get(random.nextInt(vivas.size()));
            enviarDesafio(replica, e.chunkId, e.tamanho, d);
            return; // um POSSE? por ronda
        }
    }

    /** Desafios esgotados: se o líder ainda tiver o .bin em selados/, gera mais. */
    private Desafios.Desafio regenerar(String chunkId) {
        Path bin = pastaSelados.resolve(chunkId + ".bin");
        if (!Files.exists(bin)) {
            return null;
        }
        try {
            byte[] b = Files.readAllBytes(bin);
            if (!ChunkCrypto.sha256Hex(b).equals(chunkId)) {
                return null;
            }
            desafios.gerar(chunkId, b);
            return desafios.usar(chunkId);
        } catch (IOException ex) {
            return null;
        }
    }

    private void enviarDesafio(String replica, String chunkId, long tamanho, Desafios.Desafio d) {
        String pedido = pedidos.novo();
        CompletableFuture<Wire.Posse> f = pedidos.esperar(pedido, replica);
        long t0 = System.nanoTime();
        publicador.publish(Wire.topicoReplica(replica),
                new Wire.PedidoPosse(pedido, chunkId, d.inicio(), d.comprimento(), d.nonce()).encode());
        f.orTimeout(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS).whenComplete((posse, ex) -> {
            try {
                if (ex != null) {
                    pedidos.cancelar(pedido);
                    if (!registry.viva(replica) && !Wire.falha("so-vivas")) {
                        // A réplica deixou de dar HB entretanto (SUSPEITA ou MORTA): o silêncio
                        // explica-se pela falha de comunicação, não prova que perdeu os bytes.
                        // Coerente com "SUSPEITA não provoca reparações": a cópia mantém-se.
                        Eventos.registar("POSSE_INCONCLUSIVO " + chunkId + ";" + replica + ";"
                                + registry.estado(replica));
                        return;
                    }
                    // Sem resposta: a cópia deixa de contar (a reparação faz-se na ronda seguinte).
                    catalogo.removerReplica(chunkId, replica);
                    Eventos.registar("POSSE_FALHOU " + chunkId + ";" + replica + ";SEM-RESPOSTA");
                    return;
                }
                registry.registarResposta(replica, (System.nanoTime() - t0) / 1_000_000);
                if (d.esperado().equals(posse.hash())) {
                    Eventos.registar("POSSE_OK " + chunkId + ";" + replica);
                } else {
                    // Resposta errada: os bytes da réplica não são os do chunk. A cópia é
                    // retirada e apagada, para não voltar ao catálogo pelo INVENTARIO.
                    Eventos.registar("POSSE_FALHOU " + chunkId + ";" + replica + ";RESPOSTA-ERRADA");
                    apagar(replica, chunkId, tamanho, "POSSE_FALHOU");
                }
            } catch (RuntimeException e) {
                Eventos.registar("ERRO a avaliar POSSE: " + e);
            }
        });
    }

    // ================================================================
    // 4. Manifesto
    // ================================================================

    synchronized void publicarManifesto() {
        long agora = System.currentTimeMillis();
        long g = catalogo.geracao();
        List<String> vivas = registry.vivas();
        if (vivas.isEmpty() || (catalogo.tamanho() == 0 && ultimoManifesto == null)) {
            return;
        }
        boolean mudou = g != geracaoPublicada;
        boolean periodo = agora - instantePublicacao >= Wire.MANIFESTO_MS;
        if (mudou || periodo) {
            // Nunca reutilizar uma versão: também se considera a maior anunciada nos HB.
            versaoManifesto = Math.max(versaoManifesto, registry.maiorVersaoManifesto()) + 1;
            gravarVersao(versaoManifesto);
            byte[] cat = catalogo.paraManifesto();
            Wire.Manifesto m = Manifesto.selar(masterKey, versaoManifesto, cat);
            ultimoManifesto = m;
            String msg = m.encode();
            for (String r : vivas) {
                publicador.publish(Wire.topicoReplica(r), msg);
                manifestoEnviadoEm.put(r, agora);
            }
            geracaoPublicada = g;
            instantePublicacao = agora;
            Eventos.registar("MANIFESTO " + versaoManifesto + " (" + catalogo.tamanho() + " chunks, "
                    + m.dados().length + " bytes, " + vivas.size() + " réplicas)");
            return;
        }
        // Sem alterações: só reenviar a réplicas cujo HB anuncia uma versão anterior.
        Wire.Manifesto m = ultimoManifesto;
        if (m == null) {
            return;
        }
        for (String r : vivas) {
            Long enviado = manifestoEnviadoEm.get(r);
            boolean recente = enviado != null && agora - enviado < 2 * Wire.PERIODO_HB_MS;
            if (registry.versaoManifesto(r) < m.versao() && !recente) {
                publicador.publish(Wire.topicoReplica(r), m.encode());
                manifestoEnviadoEm.put(r, agora);
            }
        }
    }

    public synchronized long versaoManifesto() {
        return versaoManifesto;
    }

    /** Recuperação total: a próxima versão tem de ser superior à mais alta recuperada. */
    public synchronized void definirVersaoMinima(long v) {
        if (v > versaoManifesto) {
            versaoManifesto = v;
            gravarVersao(v);
        }
    }

    private static long lerVersao() {
        try {
            if (Files.exists(Wire.FICH_VERSAO_MANIFESTO)) {
                return Long.parseLong(Files.readString(Wire.FICH_VERSAO_MANIFESTO).strip());
            }
        } catch (IOException | NumberFormatException e) {
            Eventos.registar("ERRO a ler " + Wire.FICH_VERSAO_MANIFESTO + ": " + e.getMessage());
        }
        return 0;
    }

    private static void gravarVersao(long v) {
        try {
            Ficheiros.escreverAtomico(Wire.FICH_VERSAO_MANIFESTO,
                    (v + "\n").getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            Eventos.registar("ERRO a gravar versão do manifesto: " + e.getMessage());
        }
    }

    // ================================================================
    // INVENTARIO
    // ================================================================

    /**
     * Chamado em cada INVENTARIO (threads do hub, ou pela recuperação total).
     *  - cópia de um chunk conhecido que o catálogo não tinha: acrescenta-a;
     *  - chunk que o catálogo não conhece: DELETE;
     *  - cópia que o catálogo atribui à réplica e que não vem na lista: retira-a
     *    (ficheiro apagado ou perdido; a reparação repõe-na).
     * Regista REGRESSO quando a réplica estava MORTA.
     */
    public void onInventario(String replica, List<String> chunkIds) {
        ultimoInventario.put(replica, System.currentTimeMillis());
        Set<String> lista = new HashSet<>(chunkIds);
        if (registry.estado(replica) == HeartbeatMonitor.Estado.MORTA) {
            Eventos.registar("REGRESSO " + replica + " (" + lista.size() + " chunks)");
        }
        registry.onInventario(replica, lista);

        Set<String> noCatalogo = catalogo.chunksDe(replica);
        int novas = 0;
        int desconhecidos = 0;
        int faltas = 0;
        for (String id : lista) {
            if (!Wire.chunkIdValido(id)) {
                continue;
            }
            if (catalogo.contem(id)) {
                if (!noCatalogo.contains(id) && !apagadoRecentemente(replica, id)) {
                    catalogo.adicionarReplica(id, replica);
                    novas++;
                }
            } else {
                apagar(replica, id, 0, "DESCONHECIDO");
                desconhecidos++;
            }
        }
        for (String id : noCatalogo) {
            if (!lista.contains(id)) {
                catalogo.removerReplica(id, replica);
                Eventos.registar("INVENTARIO_FALTA " + id + ";" + replica);
                faltas++;
            }
        }
        Eventos.registar("INVENTARIO " + replica + " " + lista.size() + " chunks (+" + novas
                + " no catálogo, " + desconhecidos + " desconhecidos, " + faltas + " em falta)");
    }
}
