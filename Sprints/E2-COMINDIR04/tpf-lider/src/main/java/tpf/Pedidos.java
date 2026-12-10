// Pedidos pendentes do líder às réplicas (FETCH → DATA, POSSE? → POSSE).
//
// Cada pedido tem um identificador gerado pelo líder: um prefixo aleatório desta
// execução + um contador. A resposta só é entregue se o pedido ainda estiver
// pendente e se vier da réplica a quem foi feito (id autenticado da ligação).
// Respostas atrasadas (depois do timeout) ou de outra execução do líder são descartadas.

package tpf;

import java.security.SecureRandom;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class Pedidos {

    private record Pendente(String replica, CompletableFuture<Object> futuro) {
    }

    private final String prefixo;
    private final AtomicLong contador = new AtomicLong();
    private final Map<String, Pendente> pendentes = new ConcurrentHashMap<>();

    public Pedidos() {
        this.prefixo = Long.toString(new SecureRandom().nextLong() & Long.MAX_VALUE, 36);
    }

    /** Identificador novo (sem ';' nem ','). */
    public String novo() {
        return prefixo + "-" + contador.incrementAndGet();
    }

    /** Regista um pedido feito a 'replica' e devolve o futuro da resposta. */
    @SuppressWarnings("unchecked")
    public <T> CompletableFuture<T> esperar(String pedido, String replica) {
        CompletableFuture<Object> f = new CompletableFuture<>();
        pendentes.put(pedido, new Pendente(replica, f));
        // Ao terminar (resposta, timeout ou cancelamento) o pedido sai do mapa.
        f.whenComplete((r, ex) -> pendentes.remove(pedido));
        return (CompletableFuture<T>) (CompletableFuture<?>) f;
    }

    /** Entrega uma resposta. Devolve false se for atrasada, desconhecida ou de outra réplica. */
    public boolean entregar(String pedido, String replicaAutenticada, Object resposta) {
        Pendente p = pendentes.get(pedido);
        if (p == null || !p.replica().equals(replicaAutenticada)) {
            return false;
        }
        return p.futuro().complete(resposta);
    }

    public void cancelar(String pedido) {
        Pendente p = pendentes.remove(pedido);
        if (p != null) {
            p.futuro().cancel(false);
        }
    }

    public int emCurso() {
        return pendentes.size();
    }
}
