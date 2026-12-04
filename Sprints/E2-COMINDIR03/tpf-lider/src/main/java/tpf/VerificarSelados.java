// Abre todos os chunks de selados/ com a master key e confere-os com registos.log.
// Verifica hash, keyVersion e GCM (Sealed.open) e que os registos recuperados
// (lsn, autor, canal, texto) são exatamente os do log, sem faltas nem repetições.
// Uso (na pasta do líder, com o líder parado ou a correr): java tpf.VerificarSelados

package tpf;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

public class VerificarSelados {

    public static void main(String[] args) throws Exception {
        Eventos.usarFicheiro(Path.of("eventos-verificacao.txt"));
        byte[] mk = Files.readAllBytes(Wire.FICH_MASTER_KEY);

        Map<Long, Registo> doLog = new TreeMap<>();
        for (String l : Files.readAllLines(Wire.FICH_REGISTOS, StandardCharsets.UTF_8)) {
            if (!l.isBlank()) {
                Registo r = Registo.deLinha(l);
                doLog.put(r.lsn(), r);
            }
        }

        List<Path> bins;
        try (Stream<Path> s = Files.list(Wire.PASTA_SELADOS)) {
            bins = s.filter(p -> p.toString().endsWith(".bin")).sorted().toList();
        }
        Map<Long, Registo> dosChunks = new TreeMap<>();
        int falhas = 0;
        List<String> linhas = new ArrayList<>();
        for (Path bin : bins) {
            String nome = bin.getFileName().toString();
            String id = nome.substring(0, nome.length() - 4);
            try {
                Sealed s = Sealed.carregar(Wire.PASTA_SELADOS, id);
                List<Registo> rs = s.registos(mk);
                for (Registo r : rs) {
                    if (dosChunks.put(r.lsn(), r) != null) {
                        falhas++;
                        linhas.add("  LSN " + r.lsn() + " repetido em " + id);
                    }
                    if (!r.equals(doLog.get(r.lsn()))) {
                        falhas++;
                        linhas.add("  LSN " + r.lsn() + " diferente do registos.log em " + id);
                    }
                }
                System.out.printf("OK    %s  lsn %d..%d  %d registos  %d bytes (%d x PAD)%n",
                        id.substring(0, 16), rs.get(0).lsn(), rs.get(rs.size() - 1).lsn(),
                        rs.size(), s.cifrado().length - 16, (s.cifrado().length - 16) / Wire.PAD_BYTES);
            } catch (Exception e) {
                falhas++;
                System.out.println("FALHA " + id.substring(0, 16) + "  " + e.getMessage());
            }
        }
        linhas.forEach(System.out::println);
        long porSelar = doLog.keySet().stream().filter(l -> !dosChunks.containsKey(l)).count();
        System.out.println(bins.size() + " chunks, " + dosChunks.size() + " registos selados, "
                + porSelar + " registos do log ainda por selar, " + falhas + " falhas");
    }
}
