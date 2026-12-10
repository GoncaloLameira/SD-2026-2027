// Registo das réplicas conhecidas pelo líder.
//
// Todos os métodos públicos são synchronized: é acedido pelas callbacks do
// WebSocket (HB, INVENTARIO, ACK, DATA, POSSE), pelo temporizador de heartbeats,
// pelo temporizador de ACK_TIMEOUT_MS, pela selagem, pelo reconciliador, pela
// recuperação e pelos comandos JDA (/estado).
// O registry nunca chama outras classes (exceto Eventos), por isso pode ser usado
// com o lock do Replicador ou do Catalog sem risco de deadlock.

package tpf;

import tpf.HeartbeatMonitor.Estado;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

public class ReplicaRegistry {

    /** Informação de uma réplica. Só é acedida com o lock do registry. */
    static final class Info {
        final String id;
        final HeartbeatMonitor monitor;
        Estado estado = Estado.VIVA;
        long quota;
        long usados;
        long reservados;
        long versaoManifesto;
        Set<String> inventario = Set.of();

        Info(String id, long agora) {
            this.id = id;
            this.monitor = new HeartbeatMonitor(agora);
        }

        long livre() {
            return quota - usados - reservados;
        }
    }

    /** Cópia imutável para /estado. */
    public record Vista(String id, Estado estado, long quota, long usados,
                        long reservados, long ultimoHb, int inventario, long versaoManifesto) {
    }

    private final Map<String, Info> replicas = new TreeMap<>();
    private final Set<String> removidas = new HashSet<>();

    // ----------------------------------------------------------------

    /** Atualiza quota e usados reportados e passa a réplica a VIVA. */
    public synchronized void onHeartbeat(String id, long usados, long quota, long agora) {
        onHeartbeat(id, usados, quota, -1, agora);
    }

    /** HB do E2-04: traz também a versão do manifesto guardado pela réplica (-1 se não traz). */
    public synchronized void onHeartbeat(String id, long usados, long quota, long versaoManifesto,
                                         long agora) {
        if (removidas.contains(id)) {
            return;
        }
        Info r = replicas.get(id);
        if (r == null) {
            r = new Info(id, agora);
            replicas.put(id, r);
            Eventos.registar("ESTADO " + id + " DESCONHECIDA -> VIVA");
        } else if (r.estado != Estado.VIVA) {
            Eventos.registar("ESTADO " + id + " " + r.estado + " -> VIVA");
        }
        r.estado = Estado.VIVA;
        r.monitor.heartbeat(agora);
        r.quota = quota;
        r.usados = usados;
        if (versaoManifesto >= 0) {
            r.versaoManifesto = versaoManifesto;
        }
    }

    public synchronized void onInventario(String id, Set<String> chunks) {
        Info r = replicas.get(id);
        if (r != null) {
            r.inventario = Set.copyOf(chunks);
        }
    }

    /** Aplica SUSPEITA_MS e MORTA_MS a todas as réplicas. Chamado pelo temporizador. */
    public synchronized void atualizarEstados(long agora) {
        for (Info r : replicas.values()) {
            Estado novo = r.monitor.estadoEm(agora);
            if (novo != r.estado) {
                Eventos.registar("ESTADO " + r.id + " " + r.estado + " -> " + novo);
                r.estado = novo;
            }
        }
    }

    /**
     * Escolhe até count réplicas para o chunk e reserva-lhes 'tamanho' bytes.
     * Tudo numa única secção sincronizada: dois chunks selados ao mesmo tempo
     * veem as reservas um do outro e não ultrapassam o espaço livre.
     */
    public synchronized List<String> reserveAndChoose(String chunkId, long tamanho,
                                                      int count, Set<String> exclude) {
        if (count <= 0) {
            return List.of();
        }
        List<Placement.Candidato> candidatos = new ArrayList<>();
        for (Info r : replicas.values()) {
            if (r.estado != Estado.MORTA) {
                candidatos.add(new Placement.Candidato(r.id, r.livre()));
            }
        }
        List<String> escolhidas = Placement.choose(chunkId, tamanho, count, candidatos, exclude);
        if (Wire.falha("sem-reserva")) {
            return escolhidas; // Falha 1: escolhe sem reservar; seleções concorrentes sobrepõem-se
        }
        for (String id : escolhidas) {
            replicas.get(id).reservados += tamanho;
        }
        return escolhidas;
    }

    /** ACK válido: o espaço passa de reservado a usado até chegar o próximo HB. */
    public synchronized void confirmarReserva(String id, long tamanho) {
        Info r = replicas.get(id);
        if (r != null && !Wire.falha("sem-reserva")) { // Falha 1: só o HB atualiza o espaço
            r.reservados = Math.max(0, r.reservados - tamanho);
            r.usados += tamanho;
        }
    }

    /** ACK_TIMEOUT_MS expirou sem ACK válido: devolve o espaço reservado. */
    public synchronized void libertar(String id, long tamanho) {
        Info r = replicas.get(id);
        if (r != null) {
            r.reservados = Math.max(0, r.reservados - tamanho);
        }
    }

    /** DELETE enviado: desconta já o espaço (o próximo HB traz o valor real). */
    public synchronized void descontar(String id, long tamanho) {
        Info r = replicas.get(id);
        if (r != null) {
            r.usados = Math.max(0, r.usados - tamanho);
        }
    }

    /** /replica-remover: deixa de aceitar HB desta réplica e exclui-a da colocação. */
    public synchronized void remover(String id) {
        removidas.add(id);
        if (replicas.remove(id) != null) {
            Eventos.registar("ESTADO " + id + " -> REMOVIDA");
        }
    }

    /** Uma réplica removida que volta a registar-se com um token novo. */
    public synchronized void reativar(String id) {
        removidas.remove(id);
    }

    public synchronized List<Vista> vistas() {
        List<Vista> l = new ArrayList<>();
        for (Info r : replicas.values()) {
            l.add(new Vista(r.id, r.estado, r.quota, r.usados, r.reservados,
                    r.monitor.ultimoHb(), r.inventario.size(), r.versaoManifesto));
        }
        return l;
    }

    public synchronized Estado estado(String id) {
        Info r = replicas.get(id);
        return r == null ? null : r.estado;
    }

    /** Uma cópia conta se a réplica é conhecida e não está MORTA (VIVA ou SUSPEITA). */
    public synchronized boolean naoMorta(String id) {
        Info r = replicas.get(id);
        return r != null && r.estado != Estado.MORTA;
    }

    public synchronized boolean viva(String id) {
        Info r = replicas.get(id);
        return r != null && r.estado == Estado.VIVA;
    }

    public synchronized List<String> vivas() {
        List<String> l = new ArrayList<>();
        for (Info r : replicas.values()) {
            if (r.estado == Estado.VIVA) {
                l.add(r.id);
            }
        }
        return l;
    }

    public synchronized long versaoManifesto(String id) {
        Info r = replicas.get(id);
        return r == null ? 0 : r.versaoManifesto;
    }

    /** Maior versão de manifesto anunciada nos HB (0 se nenhuma). */
    public synchronized long maiorVersaoManifesto() {
        long m = 0;
        for (Info r : replicas.values()) {
            m = Math.max(m, r.versaoManifesto);
        }
        return m;
    }

    /** Ordena as réplicas pelo tempo de resposta estimado (HeartbeatMonitor), mais rápida primeiro. */
    public synchronized List<String> ordenarPorResposta(Set<String> ids) {
        List<String> l = new ArrayList<>();
        for (String id : ids) {
            if (replicas.containsKey(id)) {
                l.add(id);
            }
        }
        l.sort(Comparator.comparingDouble((String id) -> replicas.get(id).monitor.tempoResposta())
                .thenComparing(id -> id));
        return l;
    }

    public synchronized void registarResposta(String id, long ms) {
        Info r = replicas.get(id);
        if (r != null) {
            r.monitor.resposta(ms);
        }
    }

    public synchronized long reservados(String id) {
        Info r = replicas.get(id);
        return r == null ? 0 : r.reservados;
    }

    public synchronized long livre(String id) {
        Info r = replicas.get(id);
        return r == null ? 0 : r.livre();
    }
}
