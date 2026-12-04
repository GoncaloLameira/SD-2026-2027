// Registo das réplicas conhecidas pelo líder.
//
// Todos os métodos públicos são synchronized: é acedido pelas callbacks do
// WebSocket (HB, INVENTARIO, ACK), pelo temporizador de heartbeats, pelo
// temporizador de ACK_TIMEOUT_MS, pela selagem e pelos comandos JDA (/estado).

package tpf;

import tpf.HeartbeatMonitor.Estado;

import java.util.ArrayList;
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
                        long reservados, long ultimoHb, int inventario) {
    }

    private final Map<String, Info> replicas = new TreeMap<>();
    private final Set<String> removidas = new HashSet<>();

    // ----------------------------------------------------------------

    /** Atualiza quota e usados reportados e passa a réplica a VIVA. */
    public synchronized void onHeartbeat(String id, long usados, long quota, long agora) {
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
        for (String id : escolhidas) {
            replicas.get(id).reservados += tamanho;
        }
        return escolhidas;
    }

    /** ACK válido: o espaço passa de reservado a usado até chegar o próximo HB. */
    public synchronized void confirmarReserva(String id, long tamanho) {
        Info r = replicas.get(id);
        if (r != null) {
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
                    r.monitor.ultimoHb(), r.inventario.size()));
        }
        return l;
    }

    public synchronized Estado estado(String id) {
        Info r = replicas.get(id);
        return r == null ? null : r.estado;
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
