// Experiência 5: fração dos chunks em que cada réplica é a primeira escolha.
// Chama Placement.choose diretamente, sem reservas, para o espaço livre ficar constante.
// Uso: java tpf.ExperienciaColocacao [nChunks]

package tpf;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class ExperienciaColocacao {

    public static void main(String[] args) {
        int n = args.length > 0 ? Integer.parseInt(args[0]) : 10_000;
        long mb = 1024L * 1024L;
        List<Placement.Candidato> replicas = List.of(
                new Placement.Candidato("r8", 8 * mb),
                new Placement.Candidato("r2", 2 * mb),
                new Placement.Candidato("r4", 4 * mb),
                new Placement.Candidato("r6", 6 * mb));

        for (double alfa : new double[]{0.0, 1.0, 2.0}) {
            Map<String, Integer> primeiras = new LinkedHashMap<>();
            for (Placement.Candidato c : replicas) {
                primeiras.put(c.id(), 0);
            }
            double somaPesos = 0;
            for (Placement.Candidato c : replicas) {
                somaPesos += Math.pow(c.livre(), alfa);
            }
            for (int i = 0; i < n; i++) {
                String chunkId = HexFormat.of().formatHex(
                        Placement.sha256(("chunk-" + i).getBytes(StandardCharsets.UTF_8)));
                // tamanho 1 byte: todas cabem (livre >= tamanho + MARGEM_BYTES)
                List<String> e = Placement.choose(chunkId, 1, 1, replicas, Set.of(), alfa);
                primeiras.merge(e.get(0), 1, Integer::sum);
            }
            System.out.printf("alfa = %.1f (%d chunks)%n", alfa, n);
            for (Placement.Candidato c : replicas) {
                double medido = 100.0 * primeiras.get(c.id()) / n;
                double esperado = 100.0 * Math.pow(c.livre(), alfa) / somaPesos;
                System.out.printf("  %-3s %d MB  medido %5.1f %%  esperado %5.1f %%%n",
                        c.id(), c.livre() / mb, medido, esperado);
            }
        }
    }
}
