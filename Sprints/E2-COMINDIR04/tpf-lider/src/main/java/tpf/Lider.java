// Junta as peças do líder e trata o que as réplicas publicam em tpf-lider.

package tpf;

import tpf.HeartbeatMonitor.Estado;

import java.io.IOException;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Lider implements PubSubHub.Ouvinte {

    public final PubSubHub hub;
    public final ReplicaRegistry registry = new ReplicaRegistry();
    public final Catalog catalogo = new Catalog(Wire.FICH_CATALOGO);
    public final Desafios desafios = new Desafios(Wire.FICH_DESAFIOS);
    public final Pedidos pedidos = new Pedidos();
    public final ScheduledExecutorService temporizador;
    public final Replicador replicador;
    public final Arquivo arquivo;
    public final Reconciler reconciler;
    public final Recovery recovery;

    /** master.key existe mas catalogo.txt não: o disco do líder perdeu-se (recuperação total). */
    private final boolean recuperacaoTotal;

    public Lider() throws IOException {
        AtomicInteger n = new AtomicInteger();
        temporizador = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "tpf-temporizador-" + n.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
        // Decidido antes de qualquer coisa criar ficheiros.
        recuperacaoTotal = Files.exists(Wire.FICH_MASTER_KEY) && !Files.exists(Wire.FICH_CATALOGO);

        catalogo.carregar();
        desafios.carregar();
        hub = new PubSubHub(Wire.PORTO, Wire.FICH_REPLICAS);
        hub.setOuvinte(this);
        replicador = new Replicador(registry, catalogo, hub::publish, temporizador);
        replicador.setDesafios(desafios);
        arquivo = new Arquivo(Wire.PASTA_SELADOS, Wire.FICH_REGISTOS, Wire.FICH_MASTER_KEY,
                catalogo, replicador);
        reconciler = new Reconciler(catalogo, registry, replicador, hub::publish, pedidos, desafios,
                arquivo.masterKey(), Wire.PASTA_SELADOS);
        recovery = new Recovery(catalogo, registry, hub::publish, pedidos, reconciler, desafios,
                arquivo.masterKey(), Wire.PASTA_SELADOS, Wire.FICH_REGISTOS);
        reconciler.setRecovery(recovery);

        if (!recuperacaoTotal && !Files.exists(Wire.FICH_CATALOGO)) {
            // 1.º arranque: o catálogo vazio passa a existir em disco, para que um arranque
            // seguinte sem catalogo.txt signifique mesmo que o disco se perdeu.
            catalogo.gravarAtomico();
        }
    }

    public void iniciar() throws IOException, InterruptedException {
        hub.start();
        temporizador.scheduleAtFixedRate(
                () -> registry.atualizarEstados(System.currentTimeMillis()),
                Wire.PERIODO_HB_MS / 2, Wire.PERIODO_HB_MS / 2, TimeUnit.MILLISECONDS);
        if (recuperacaoTotal) {
            recovery.recuperarTudo();
        }
        arquivo.iniciar(temporizador);
        reconciler.iniciar();
    }

    // ================================================================
    // Mensagens das réplicas (thread do WebSocket)
    // ================================================================

    @Override
    public void onPublicacao(String idAutenticado, String mensagem) {
        String tipo = Wire.tipo(mensagem);
        try {
            switch (tipo) {
                case "HB" -> onHb(idAutenticado, mensagem);
                case "INVENTARIO" -> onInventario(idAutenticado, mensagem);
                case "ACK" -> replicador.onAck(idAutenticado, mensagem);
                case "DATA" -> onData(idAutenticado, mensagem);
                case "POSSE" -> onPosse(idAutenticado, mensagem);
                case "MANIFESTO" -> recovery.onManifesto(idAutenticado, Wire.Manifesto.decode(mensagem));
                default -> Eventos.registar("ERRO mensagem desconhecida de " + idAutenticado + ": " + tipo);
            }
        } catch (RuntimeException e) {
            Eventos.registar("ERRO a tratar " + tipo + " de " + idAutenticado + ": " + e);
        }
    }

    /** O campo <replica> de uma resposta tem de ser a identidade autenticada da ligação. */
    private static boolean mesmaReplica(String tipo, String idLigacao, String idMensagem) {
        if (idLigacao.equals(idMensagem)) {
            return true;
        }
        Eventos.registar("ERRO " + tipo + " rejeitado: ligação " + idLigacao + " diz ser " + idMensagem);
        return false;
    }

    // HB;<id>;<usados>;<quota>;<versaoManifesto>
    private void onHb(String idLigacao, String msg) {
        String[] p = msg.split(";", -1);
        if ((p.length != 4 && p.length != 5) || !mesmaReplica("HB", idLigacao, p[1])) {
            Eventos.registar("ERRO HB inválido de " + idLigacao + ": " + msg);
            return;
        }
        long versao = p.length == 5 ? Long.parseLong(p[4]) : -1;
        registry.onHeartbeat(idLigacao, Long.parseLong(p[2]), Long.parseLong(p[3]), versao,
                System.currentTimeMillis());
    }

    // INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,...
    private void onInventario(String idLigacao, String msg) {
        Wire.Inventario inv = Wire.Inventario.decode(msg);
        if (!mesmaReplica("INVENTARIO", idLigacao, inv.replica())) {
            return;
        }
        if (recovery.emCurso()) {
            recovery.guardarInventario(idLigacao, inv.chunkIds());
        } else {
            reconciler.onInventario(idLigacao, inv.chunkIds());
        }
    }

    private void onData(String idLigacao, String msg) {
        Wire.Data d = Wire.Data.decode(msg);
        if (mesmaReplica("DATA", idLigacao, d.replica()) && !pedidos.entregar(d.pedido(), idLigacao, d)) {
            Eventos.registar("DATA-DESCARTADA " + d.chunkId() + ";" + idLigacao + " (pedido "
                    + d.pedido() + " expirado ou desconhecido)");
        }
    }

    private void onPosse(String idLigacao, String msg) {
        Wire.Posse p = Wire.Posse.decode(msg);
        if (mesmaReplica("POSSE", idLigacao, p.replica()) && !pedidos.entregar(p.pedido(), idLigacao, p)) {
            Eventos.registar("POSSE-DESCARTADA " + idLigacao + " (pedido " + p.pedido()
                    + " expirado ou desconhecido)");
        }
    }

    @Override
    public void onRegisto(String id) {
        registry.reativar(id);
    }

    // ================================================================
    // Comandos
    // ================================================================

    /**
     * /rajada: injeta n registos sintéticos pelo mesmo método do /registar, numa thread
     * própria e por ordem (registo i tem o LSN anterior ao do registo i+1).
     * Cada texto tem cerca de 256 bytes, para /rajada 500 0 encher vários chunks.
     */
    public void iniciarRajada(String autor, String canal, long n, long intervaloMs) {
        Thread t = new Thread(() -> {
            String enchimento = "x".repeat(232);
            for (long i = 1; i <= n; i++) {
                try {
                    arquivo.registar(autor, canal,
                            String.format("rajada %d/%d %s", i, n, enchimento));
                    if (intervaloMs > 0) {
                        Thread.sleep(intervaloMs);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (IOException e) {
                    Eventos.registar("ERRO rajada: " + e.getMessage());
                    return;
                }
            }
        }, "tpf-rajada");
        t.setDaemon(true);
        t.start();
    }

    public boolean removerReplica(String id) throws IOException {
        boolean existia = hub.removerReplica(id);
        registry.remover(id);
        return existia;
    }

    /** /config r <n>: o reconciliador converge para o novo R nas rondas seguintes. */
    public void configurarR(int r) {
        int antigo = Wire.R;
        Wire.R = r;
        Eventos.registar("CONFIG r " + antigo + " -> " + r);
    }

    /** /recuperar <de> <ate>: lê só das réplicas. */
    public Recovery.Resultado recuperar(long de, long ate) {
        return recovery.recuperarDetalhado(de, ate);
    }

    /** Texto do /estado. */
    public String textoEstado() {
        List<Catalog.EntradaCatalogo> entradas = catalogo.entradas();
        Map<String, Integer> chunksPorReplica = new HashMap<>();
        int r = Wire.R;
        int selado = 0;
        int duravel = 0;
        int menos = 0;
        int exato = 0;
        int mais = 0;
        for (Catalog.EntradaCatalogo e : entradas) {
            if (e.estado() == Catalog.EstadoChunk.DURAVEL) {
                duravel++;
            } else {
                selado++;
            }
            int n = catalogo.copiasNaoMortas(e.chunkId, registry).size();
            if (n < r) {
                menos++;
            } else if (n == r) {
                exato++;
            } else {
                mais++;
            }
            for (String id : e.replicas()) {
                chunksPorReplica.merge(id, 1, Integer::sum);
            }
        }

        StringBuilder sb = new StringBuilder();
        sb.append("**Réplicas** (R=").append(r)
                .append(", DURAVEL com ").append(Wire.acksNecessarios()).append(" ACK)\n");
        Set<String> mostradas = new HashSet<>();
        for (ReplicaRegistry.Vista v : registry.vistas()) {
            mostradas.add(v.id());
            sb.append(String.format("`%s` %s — %s / %s (reservado %s) — %d chunks — manifesto v%d%s%n",
                    v.id(), v.estado(), mb(v.usados()), mb(v.quota()), mb(v.reservados()),
                    chunksPorReplica.getOrDefault(v.id(), 0), v.versaoManifesto(),
                    hub.estaLigada(v.id()) ? "" : " — desligada"));
        }
        for (String id : hub.replicasRegistadas()) {
            if (!mostradas.contains(id)) {
                sb.append(String.format("`%s` sem heartbeats — %d chunks%n",
                        id, chunksPorReplica.getOrDefault(id, 0)));
            }
        }
        if (registry.vistas().isEmpty() && hub.replicasRegistadas().isEmpty()) {
            sb.append("(nenhuma réplica)\n");
        }
        sb.append("\n**Chunks**: ").append(entradas.size())
                .append(" — SELADO ").append(selado)
                .append(", DURAVEL ").append(duravel)
                .append("\n**Cópias** (réplicas não MORTA): <R ").append(menos)
                .append(", =R ").append(exato)
                .append(", >R ").append(mais)
                .append("\n**Reparações em curso**: ").append(replicador.reparacoesEmCurso())
                .append("\n**Manifesto**: v").append(reconciler.versaoManifesto())
                .append(" — desafios de posse por usar: ").append(desafios.total());
        return sb.toString();
    }

    private static String mb(long bytes) {
        if (bytes < 1024 * 1024) {
            return String.format("%.1f KB", bytes / 1024.0);
        }
        return String.format("%.2f MB", bytes / (1024.0 * 1024.0));
    }

    /** Usado em /estado e nos testes. */
    public Estado estadoReplica(String id) {
        return registry.estado(id);
    }
}
