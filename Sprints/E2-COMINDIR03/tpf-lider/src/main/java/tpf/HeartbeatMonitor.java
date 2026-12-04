// Monitor de heartbeats de uma réplica.
// Cada réplica tem o seu; o ReplicaRegistry pergunta-lhe o estado em cada instante.

package tpf;

public class HeartbeatMonitor {

    public enum Estado { VIVA, SUSPEITA, MORTA }

    private final long suspeitaMs;
    private final long mortaMs;
    private volatile long ultimoHb;

    public HeartbeatMonitor(long agora) {
        this(agora, Wire.SUSPEITA_MS, Wire.MORTA_MS);
    }

    public HeartbeatMonitor(long agora, long suspeitaMs, long mortaMs) {
        this.ultimoHb = agora;
        this.suspeitaMs = suspeitaMs;
        this.mortaMs = mortaMs;
    }

    public void heartbeat(long agora) {
        ultimoHb = agora;
    }

    public long ultimoHb() {
        return ultimoHb;
    }

    /** Estado que a réplica deve ter no instante 'agora', só pelos heartbeats. */
    public Estado estadoEm(long agora) {
        long silencio = agora - ultimoHb;
        if (silencio >= mortaMs) {
            return Estado.MORTA;
        }
        if (silencio >= suspeitaMs) {
            return Estado.SUSPEITA;
        }
        return Estado.VIVA;
    }
}
