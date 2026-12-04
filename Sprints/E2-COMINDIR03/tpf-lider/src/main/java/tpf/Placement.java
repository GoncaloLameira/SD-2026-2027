// Colocação por rendezvous hashing ponderado pelo espaço livre.
//
// Pontuação de cada réplica para um chunk: livre^ALFA / -ln(u),
// com u em ]0,1[ obtido de SHA-256(chunkId + "|" + replicaId).
// Como -ln(u) segue uma exponencial de parâmetro 1, a réplica com maior
// pontuação é a primeira escolha com probabilidade peso / soma dos pesos,
// em que peso = livre^ALFA.

package tpf;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

public final class Placement {

    /** Uma réplica candidata e o seu espaço livre efetivo (quota − usados − reservados). */
    public record Candidato(String id, long livre) {
    }

    private record Pontuado(String id, double pontuacao) {
    }

    private static final double DOIS_53 = 9007199254740992.0; // 2^53

    private Placement() {
    }

    public static List<String> choose(String chunkId, long tamanho, int count,
                                      Collection<Candidato> vivas, Set<String> exclude) {
        return choose(chunkId, tamanho, count, vivas, exclude, Wire.ALFA);
    }

    /**
     * Mantém os candidatos não excluídos com livre >= tamanho + MARGEM_BYTES,
     * ordena-os por pontuação decrescente e devolve até count ids.
     * Para o mesmo chunk e o mesmo estado o resultado é sempre o mesmo.
     */
    public static List<String> choose(String chunkId, long tamanho, int count,
                                      Collection<Candidato> vivas, Set<String> exclude,
                                      double alfa) {
        List<Pontuado> lista = new ArrayList<>();
        for (Candidato c : vivas) {
            if (exclude.contains(c.id())) {
                continue;
            }
            if (c.livre() < tamanho + Wire.MARGEM_BYTES) {
                continue;
            }
            lista.add(new Pontuado(c.id(), pontuacao(chunkId, c.id(), c.livre(), alfa)));
        }
        // Desempate pelo id para a ordem não depender da ordem de entrada.
        lista.sort(Comparator.comparingDouble(Pontuado::pontuacao).reversed()
                .thenComparing(Pontuado::id));

        List<String> escolhidas = new ArrayList<>();
        for (int i = 0; i < lista.size() && i < count; i++) {
            escolhidas.add(lista.get(i).id());
        }
        return escolhidas;
    }

    static double pontuacao(String chunkId, String replicaId, long livre, double alfa) {
        double u = u(chunkId, replicaId);
        return Math.pow((double) livre, alfa) / -Math.log(u);
    }

    /** Primeiros 53 bits de SHA-256(chunkId|replicaId), mapeados para (v + 0.5) / 2^53. */
    static double u(String chunkId, String replicaId) {
        byte[] h = sha256((chunkId + "|" + replicaId).getBytes(StandardCharsets.UTF_8));
        long v = 0;
        for (int i = 0; i < 8; i++) {
            v = (v << 8) | (h[i] & 0xFF);
        }
        v >>>= 11; // fica com os 53 bits mais significativos
        return (v + 0.5) / DOIS_53;
    }

    static byte[] sha256(byte[] dados) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(dados);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
