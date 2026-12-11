// Junta as peças do líder e trata o que as réplicas publicam em tpf-lider.

package tpf;

import tpf.HeartbeatMonitor.Estado;

import java.io.IOException;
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
    public final ScheduledExecutorService temporizador;
    public final Replicador replicador;
    public final Arquivo arquivo;

    public Lider() throws IOException {
        AtomicInteger n = new AtomicInteger();
        temporizador = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "tpf-temporizador-" + n.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
        catalogo.carregar();
        hub = new PubSubHub(Wire.PORTO, Wire.FICH_REPLICAS);
        hub.setOuvinte(this);
        replicador = new Replicador(registry, catalogo, hub::publish, temporizador);
        arquivo = new Arquivo(Wire.PASTA_SELADOS, Wire.FICH_REGISTOS, Wire.FICH_MASTER_KEY,
                catalogo, replicador);
    }

    public void iniciar() throws IOException {
        hub.start();
        temporizador.scheduleAtFixedRate(
                () -> registry.atualizarEstados(System.currentTimeMillis()),
                Wire.PERIODO_HB_MS / 2, Wire.PERIODO_HB_MS / 2, TimeUnit.MILLISECONDS);
        arquivo.iniciar(temporizador);
    }

    // ================================================================
    // Mensagens das réplicas (thread do WebSocket)
    // ================================================================

    @Override
    public void onPublicacao(String idAutenticado, String mensagem) {
        int i = mensagem.indexOf(';');
        String tipo = i < 0 ? mensagem : mensagem.substring(0, i);
        try {
            switch (tipo) {
                case "HB" -> onHb(idAutenticado, mensagem);
                case "INVENTARIO" -> onInventario(idAutenticado, mensagem);
                case "ACK" -> replicador.onAck(idAutenticado, mensagem);
                default -> Eventos.registar("ERRO mensagem desconhecida de " + idAutenticado + ": " + tipo);
            }
        } catch (RuntimeException e) {
            Eventos.registar("ERRO a tratar " + tipo + " de " + idAutenticado + ": " + e);
        }
    }

    // HB;<id>;<usados>;<quota>
    private void onHb(String idLigacao, String msg) {
        String[] p = msg.split(";", -1);
        if (p.length != 4 || !p[1].equals(idLigacao)) {
            Eventos.registar("ERRO HB inválido de " + idLigacao + ": " + msg);
            return;
        }
        registry.onHeartbeat(idLigacao, Long.parseLong(p[2]), Long.parseLong(p[3]),
                System.currentTimeMillis());
    }

    // INVENTARIO;<id>;<c1>,<c2>,...
    private void onInventario(String idLigacao, String msg) {
        String[] p = msg.split(";", -1);
        if (p.length != 3 || !p[1].equals(idLigacao)) {
            Eventos.registar("ERRO INVENTARIO inválido de " + idLigacao);
            return;
        }
        Set<String> chunks = new HashSet<>();
        if (!p[2].isEmpty()) {
            for (String c : p[2].split(",")) {
                chunks.add(c);
            }
        }
        registry.onInventario(idLigacao, chunks);
        Eventos.registar("INVENTARIO " + idLigacao + " " + chunks.size() + " chunks");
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

    /** Texto do /estado. */
    public String textoEstado() {
        List<Catalog.EntradaCatalogo> entradas = catalogo.entradas();
        Map<String, Integer> chunksPorReplica = new HashMap<>();
        int selado = 0;
        int duravel = 0;
        int sub = 0;
        for (Catalog.EntradaCatalogo e : entradas) {
            if (e.estado() == Catalog.EstadoChunk.DURAVEL) {
                duravel++;
            } else {
                selado++;
            }
            Set<String> rs = e.replicas();
            if (rs.size() < Wire.R) {
                sub++;
            }
            for (String r : rs) {
                chunksPorReplica.merge(r, 1, Integer::sum);
            }
        }

        StringBuilder sb = new StringBuilder();
        sb.append("**Réplicas** (R=").append(Wire.R)
                .append(", DURAVEL com ").append(Wire.acksNecessarios()).append(" ACK)\n");
        Set<String> mostradas = new HashSet<>();
        for (ReplicaRegistry.Vista v : registry.vistas()) {
            mostradas.add(v.id());
            sb.append(String.format("`%s` %s — %s / %s (reservado %s) — %d chunks%s%n",
                    v.id(), v.estado(), mb(v.usados()), mb(v.quota()), mb(v.reservados()),
                    chunksPorReplica.getOrDefault(v.id(), 0),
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
                .append(", subreplicados ").append(sub);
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
