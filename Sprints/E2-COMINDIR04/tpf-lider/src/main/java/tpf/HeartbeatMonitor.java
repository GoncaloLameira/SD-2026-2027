// Monitor de heartbeats de uma réplica.
// Cada réplica tem o seu; o ReplicaRegistry pergunta-lhe o estado em cada instante.
//
// E2-04: também estima o "tempo de resposta" da réplica, usado pelo pedirChunk para
// escolher primeiro a réplica mais rápida. O HB é unidirecional, por isso a estimativa
// junta duas médias exponenciais (EWMA, peso 0,2 para a amostra nova):
//   - o atraso de cada HB em relação ao período esperado (intervalo − PERIODO_HB_MS);
//   - o tempo medido nas respostas a pedidos do líder (FETCH → DATA, POSSE? → POSSE).

package tpf;

public class HeartbeatMonitor {

    public enum Estado { VIVA, SUSPEITA, MORTA }

    private static final double PESO = 0.2;

    private final long suspeitaMs;
    private final long mortaMs;
    private volatile long ultimoHb;
    private boolean temHb = false;
    private double atrasoHb = 0;      // ms (EWMA)
    private double resposta = 0;      // ms (EWMA)

    public HeartbeatMonitor(long agora) {
        this(agora, Wire.SUSPEITA_MS, Wire.MORTA_MS);
    }

    public HeartbeatMonitor(long agora, long suspeitaMs, long mortaMs) {
        this.ultimoHb = agora;
        this.suspeitaMs = suspeitaMs;
        this.mortaMs = mortaMs;
    }

    public synchronized void heartbeat(long agora) {
        if (temHb) {
            long atraso = Math.max(0, (agora - ultimoHb) - Wire.PERIODO_HB_MS);
            atrasoHb = (1 - PESO) * atrasoHb + PESO * atraso;
        }
        temHb = true;
        ultimoHb = agora;
    }

    /** Tempo, em ms, que uma resposta a um pedido do líder demorou a chegar. */
    public synchronized void resposta(long ms) {
        resposta = resposta == 0 ? ms : (1 - PESO) * resposta + PESO * ms;
    }

    /** Estimativa usada para ordenar as réplicas (menor é melhor). */
    public synchronized double tempoResposta() {
        return atrasoHb + resposta;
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
