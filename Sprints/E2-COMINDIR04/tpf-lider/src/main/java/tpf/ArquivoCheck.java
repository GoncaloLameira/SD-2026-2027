// Ferramenta de análise do arquivo (só lê ficheiros; não precisa do líder nem das réplicas a correr).
//
// Uso: java tpf.ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]
//
//   <pastaLider>    pasta de trabalho do líder: registos.log, catalogo.txt e todos os
//                   eventos-lider*.txt. Para a secção 1, guardar os eventos da execução de
//                   referência (antes de apagar o disco do líder) com um nome como
//                   eventos-lider-referencia.txt: são lidos todos os eventos-lider*.txt.
//   <pastaReplica>  uma pasta dados-<id>, ou uma pasta que contenha pastas dados-<id>
//                   (a pasta de onde as réplicas foram lançadas). A quota de cada réplica
//                   é lida do eventos-<id>.txt ao lado de dados-<id> (linha ARRANQUE quota=...).
//   falhas.txt      opcional; linhas <replica>;<instante>, com o instante em ms desde 1970
//                   ou no formato "yyyy-MM-dd HH:mm:ss[.SSS]" (o mesmo dos eventos).
//
// R para a secção 2: -Dtpf.r (por omissão 3).
//
// Secções: 1. Durabilidade  2. Replicação final  3. Ocupação  4. Reparações
//          5. Zero-knowledge  6. Integridade

package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

public class ArquivoCheck {

    private static final DateTimeFormatter FORMATO = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    /** Uma linha de eventos-lider*.txt: instante;EVENTO;detalhe. */
    record Evento(long t, String tipo, String detalhe) {
    }

    record Replica(String id, Path dados, long quota, Map<String, Long> chunks, Set<String> validos,
                   int recusasQuota) {
    }

    private final Path pastaLider;
    private final List<Evento> eventos = new ArrayList<>();
    private final List<Replica> replicas = new ArrayList<>();
    private final Map<Long, Registo> finais = new TreeMap<>();
    private final Map<String, Catalog.EntradaCatalogo> catalogo = new LinkedHashMap<>();
    private final int r = Wire.R;

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Uso: java tpf.ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            System.exit(2);
        }
        Path falhas = null;
        List<Path> pastas = new ArrayList<>();
        for (int i = 1; i < args.length; i++) {
            Path p = Path.of(args[i]);
            if (i == args.length - 1 && Files.isRegularFile(p)) {
                falhas = p;
            } else {
                pastas.add(p);
            }
        }
        ArquivoCheck c = new ArquivoCheck(Path.of(args[0]));
        c.carregar(pastas);
        c.durabilidade();
        c.replicacao();
        c.ocupacao();
        c.reparacoes(falhas);
        c.zeroKnowledge();
        c.integridade();
    }

    ArquivoCheck(Path pastaLider) {
        this.pastaLider = pastaLider;
    }

    // ================================================================
    // Leitura
    // ================================================================

    void carregar(List<Path> pastas) throws IOException {
        List<Path> fichEventos;
        try (Stream<Path> s = Files.list(pastaLider)) {
            fichEventos = s.filter(p -> p.getFileName().toString().matches("eventos-lider.*\\.txt"))
                    .sorted().toList();
        }
        for (Path f : fichEventos) {
            for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) {
                String[] p = l.split(";", 3);
                if (p.length < 2) {
                    continue;
                }
                try {
                    eventos.add(new Evento(instante(p[0]), p[1], p.length > 2 ? p[2] : ""));
                } catch (RuntimeException e) {
                    // linha que não é um evento (por exemplo, texto solto na consola)
                }
            }
        }
        eventos.sort((a, b) -> Long.compare(a.t(), b.t()));

        Path log = pastaLider.resolve("registos.log");
        if (Files.exists(log)) {
            for (String l : Files.readAllLines(log, StandardCharsets.UTF_8)) {
                if (!l.isBlank()) {
                    Registo rg = Registo.deLinha(l);
                    finais.put(rg.lsn(), rg);
                }
            }
        }
        Path cat = pastaLider.resolve("catalogo.txt");
        if (Files.exists(cat)) {
            for (String l : Files.readAllLines(cat, StandardCharsets.UTF_8)) {
                if (!l.isBlank()) {
                    Catalog.EntradaCatalogo e = Catalog.EntradaCatalogo.deLinha(l.strip());
                    catalogo.put(e.chunkId, e);
                }
            }
        }

        for (Path p : pastas) {
            if (p.getFileName().toString().startsWith("dados-")) {
                replicas.add(lerReplica(p));
            } else {
                try (Stream<Path> s = Files.list(p)) {
                    for (Path d : s.filter(x -> Files.isDirectory(x)
                            && x.getFileName().toString().startsWith("dados-")).sorted().toList()) {
                        replicas.add(lerReplica(d));
                    }
                }
            }
        }
        System.out.println("ArquivoCheck: " + fichEventos.size() + " ficheiros de eventos ("
                + eventos.size() + " eventos), " + finais.size() + " registos em registos.log, "
                + catalogo.size() + " chunks no catálogo, " + replicas.size() + " réplicas, R=" + r);
    }

    private Replica lerReplica(Path dados) throws IOException {
        String id = dados.getFileName().toString().substring("dados-".length());
        Map<String, Long> chunks = new TreeMap<>();
        Set<String> validos = new HashSet<>();
        try (Stream<Path> s = Files.list(dados)) {
            for (Path f : s.toList()) {
                String n = f.getFileName().toString();
                if (n.endsWith(".bin") && Wire.chunkIdValido(n.substring(0, n.length() - 4))) {
                    String cid = n.substring(0, n.length() - 4);
                    byte[] b = Files.readAllBytes(f);
                    chunks.put(cid, (long) b.length);
                    if (ChunkCrypto.sha256Hex(b).equals(cid)) {
                        validos.add(cid);
                    }
                }
            }
        }
        long quota = -1;
        int recusas = 0;
        Path ev = dados.toAbsolutePath().getParent().resolve("eventos-" + id + ".txt");
        if (Files.exists(ev)) {
            for (String l : Files.readAllLines(ev, StandardCharsets.UTF_8)) {
                int i = l.indexOf("ARRANQUE quota=");
                if (i >= 0) {
                    String q = l.substring(i + "ARRANQUE quota=".length()).split(" ")[0];
                    quota = Long.parseLong(q);
                }
                if (l.contains(" QUOTA ")) {
                    recusas++;
                }
            }
        }
        return new Replica(id, dados, quota, chunks, validos, recusas);
    }

    static long instante(String s) {
        s = s.strip();
        if (s.matches("\\d+")) {
            return Long.parseLong(s);
        }
        if (s.length() == 19) {
            s = s + ".000";
        }
        return LocalDateTime.parse(s, FORMATO).atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }

    static String hora(long t) {
        return LocalDateTime.ofInstant(java.time.Instant.ofEpochMilli(t), ZoneId.systemDefault()).format(FORMATO);
    }

    private static String curto(String chunkId) {
        return chunkId.substring(0, Math.min(12, chunkId.length()));
    }

    private static void titulo(String t) {
        System.out.println();
        System.out.println("=== " + t + " ===");
    }

    // ================================================================
    // 1. Durabilidade
    // ================================================================

    void durabilidade() {
        titulo("1. Durabilidade");
        Set<Long> registados = new TreeSet<>();
        Map<String, long[]> selados = new LinkedHashMap<>();
        Set<String> duraveis = new HashSet<>();
        for (Evento e : eventos) {
            switch (e.tipo()) {
                case "REGISTO" -> {
                    if (e.detalhe().startsWith("lsn=")) {
                        registados.add(Long.parseLong(e.detalhe().substring(4).split(" ")[0]));
                    }
                }
                case "SELADO" -> {
                    String[] p = e.detalhe().split(" ");
                    if (p.length >= 2 && p[1].startsWith("lsn=")) {
                        String[] ab = p[1].substring(4).split("\\.\\.");
                        selados.put(p[0], new long[]{Long.parseLong(ab[0]), Long.parseLong(ab[1])});
                    }
                }
                case "DURAVEL" -> duraveis.add(e.detalhe().split(" ")[0]);
                default -> {
                }
            }
        }
        List<Long> nuncaSelados = new ArrayList<>();
        List<Long> semDuravel = new ArrayList<>();
        List<Long> duraveisPerdidos = new ArrayList<>();
        for (long lsn : registados) {
            if (finais.containsKey(lsn)) {
                continue;
            }
            String chunk = null;
            for (Map.Entry<String, long[]> s : selados.entrySet()) {
                if (lsn >= s.getValue()[0] && lsn <= s.getValue()[1]) {
                    chunk = s.getKey();
                    if (duraveis.contains(chunk)) {
                        break;
                    }
                }
            }
            if (chunk == null) {
                nuncaSelados.add(lsn);
            } else if (!duraveis.contains(chunk)) {
                semDuravel.add(lsn);
            } else {
                duraveisPerdidos.add(lsn);
            }
        }
        System.out.println("LSN registados na referência: " + registados.size()
                + "; no registos.log final: " + finais.size());
        System.out.println("Em falta, nunca selados:        " + nuncaSelados.size() + " " + intervalos(nuncaSelados));
        System.out.println("Em falta, selados sem DURAVEL:  " + semDuravel.size() + " " + intervalos(semDuravel));
        System.out.println("Em falta, DURAVEL (perda real): " + duraveisPerdidos.size() + " " + intervalos(duraveisPerdidos));
        System.out.println("Registos duráveis perdidos: " + duraveisPerdidos.size());
    }

    static String intervalos(List<Long> l) {
        if (l.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder("[");
        long ini = l.get(0);
        long ant = ini;
        for (int i = 1; i <= l.size(); i++) {
            if (i < l.size() && l.get(i) == ant + 1) {
                ant = l.get(i);
                continue;
            }
            if (sb.length() > 1) {
                sb.append(", ");
            }
            sb.append(ini == ant ? Long.toString(ini) : ini + "-" + ant);
            if (i < l.size()) {
                ini = l.get(i);
                ant = ini;
            }
        }
        return sb.append("]").toString();
    }

    // ================================================================
    // 2. Replicação final
    // ================================================================

    void replicacao() {
        titulo("2. Replicação final");
        Set<String> todos = new TreeSet<>(catalogo.keySet());
        for (Replica rp : replicas) {
            todos.addAll(rp.chunks().keySet());
        }
        int menos = 0;
        int exato = 0;
        int mais = 0;
        int diferentes = 0;
        System.out.printf("%-12s %-9s %-24s %-24s %s%n", "chunk", "lsn", "de facto (hash ok)", "catálogo", "nota");
        for (String c : todos) {
            Set<String> facto = new TreeSet<>();
            Set<String> corrompidas = new TreeSet<>();
            for (Replica rp : replicas) {
                if (rp.validos().contains(c)) {
                    facto.add(rp.id());
                } else if (rp.chunks().containsKey(c)) {
                    corrompidas.add(rp.id());
                }
            }
            Catalog.EntradaCatalogo e = catalogo.get(c);
            Set<String> cat = e == null ? Set.of() : new TreeSet<>(e.replicas());
            int n = facto.size();
            if (n < r) {
                menos++;
            } else if (n == r) {
                exato++;
            } else {
                mais++;
            }
            List<String> nota = new ArrayList<>();
            if (e == null) {
                nota.add("fora do catálogo");
            }
            if (!facto.equals(cat)) {
                nota.add("difere do catálogo");
                diferentes++;
            }
            if (!corrompidas.isEmpty()) {
                nota.add("corrompido em " + corrompidas);
            }
            System.out.printf("%-12s %-9s %-24s %-24s %s%n", curto(c),
                    e == null ? "?" : e.lsnDe + "-" + e.lsnAte, facto, cat, String.join("; ", nota));
        }
        System.out.println("Chunks com menos de R cópias: " + menos + "; exatamente R: " + exato
                + "; mais de R: " + mais + "; diferenças face ao catálogo: " + diferentes);
    }

    // ================================================================
    // 3. Ocupação
    // ================================================================

    void ocupacao() {
        titulo("3. Ocupação");
        List<Double> pcts = new ArrayList<>();
        System.out.printf("%-10s %12s %12s %8s %s%n", "réplica", "usados", "quota", "%", "nota");
        for (Replica rp : replicas) {
            long usados = rp.chunks().values().stream().mapToLong(Long::longValue).sum();
            double pct = rp.quota() > 0 ? 100.0 * usados / rp.quota() : Double.NaN;
            if (!Double.isNaN(pct)) {
                pcts.add(pct);
            }
            List<String> nota = new ArrayList<>();
            if (pct > 100) {
                nota.add("ACIMA DA QUOTA");
            }
            if (rp.recusasQuota() > 0) {
                nota.add(rp.recusasQuota() + " STORE recusados por QUOTA (sobreposição de reservas)");
            }
            System.out.printf("%-10s %12d %12s %7.1f%% %s%n", rp.id(), usados,
                    rp.quota() < 0 ? "?" : Long.toString(rp.quota()), pct, String.join("; ", nota));
        }
        double media = pcts.stream().mapToDouble(Double::doubleValue).average().orElse(0);
        double var = pcts.stream().mapToDouble(p -> (p - media) * (p - media)).average().orElse(0);
        System.out.printf("Média %.2f %%, desvio-padrão das percentagens %.2f pontos%n", media, Math.sqrt(var));
    }

    // ================================================================
    // 4. Reparações
    // ================================================================

    void reparacoes(Path falhas) throws IOException {
        titulo("4. Reparações");
        if (falhas == null) {
            System.out.println("(sem falhas.txt)");
            return;
        }
        List<String[]> lista = new ArrayList<>();
        for (String l : Files.readAllLines(falhas, StandardCharsets.UTF_8)) {
            if (!l.isBlank() && !l.startsWith("#")) {
                lista.add(l.strip().split(";", 2));
            }
        }
        lista.sort((a, b) -> Long.compare(instante(a[1]), instante(b[1])));
        for (int i = 0; i < lista.size(); i++) {
            String rep = lista.get(i)[0];
            long tFalha = instante(lista.get(i)[1]);
            long tFim = i + 1 < lista.size() ? instante(lista.get(i + 1)[1]) : Long.MAX_VALUE;

            Long tMorta = null;
            Long tPrimeira = null;
            Long tUltimoAck = null;
            Long tRegresso = null;
            Set<String> reparados = new LinkedHashSet<>();
            Set<String> pares = new HashSet<>();
            int excesso = 0;
            for (Evento e : eventos) {
                if (e.t() < tFalha || e.t() >= tFim) {
                    continue;
                }
                if (tMorta == null && e.tipo().equals("ESTADO")
                        && e.detalhe().startsWith(rep + " ") && e.detalhe().endsWith("-> MORTA")) {
                    tMorta = e.t();
                }
                if (tMorta != null && e.tipo().equals("REPARACAO")) {
                    String[] p = e.detalhe().split(";");
                    if (tPrimeira == null) {
                        tPrimeira = e.t();
                    }
                    reparados.add(p[0]);
                    pares.add(p[0] + " " + p[2]);
                }
                if (e.tipo().equals("ACK") && pares.contains(e.detalhe().strip())) {
                    tUltimoAck = e.t();
                }
                if (tRegresso == null && e.tipo().equals("REGRESSO") && e.detalhe().startsWith(rep + " ")) {
                    tRegresso = e.t();
                }
                if (tRegresso != null && e.tipo().equals("REMOVIDO") && e.detalhe().endsWith(";EXCESSO")) {
                    excesso++;
                }
            }
            System.out.println("Falha de " + rep + " em " + hora(tFalha));
            System.out.println("  MORTA:              " + (tMorta == null ? "-" : hora(tMorta) + " (+" + (tMorta - tFalha) + " ms)"));
            System.out.println("  primeira REPARACAO: " + (tPrimeira == null ? "-" : hora(tPrimeira) + " (+" + (tPrimeira - tFalha) + " ms)"));
            System.out.println("  último ACK:         " + (tUltimoAck == null ? "-" : hora(tUltimoAck) + " (+" + (tUltimoAck - tFalha) + " ms)"
                    + (tPrimeira == null ? "" : "; duração da reparação " + (tUltimoAck - tPrimeira) + " ms")));
            System.out.println("  chunks reparados:   " + reparados.size());
            System.out.println("  regresso:           " + (tRegresso == null ? "-" : hora(tRegresso)
                    + "; cópias em excesso removidas: " + excesso));
        }
    }

    // ================================================================
    // 5. Zero-knowledge
    // ================================================================

    void zeroKnowledge() throws IOException {
        titulo("5. Zero-knowledge");
        // Todas as sequências de 9 bytes (mais de 8 caracteres) dos textos do registos.log.
        Set<String> janelas = new HashSet<>();
        for (Registo rg : finais.values()) {
            byte[] b = rg.texto().getBytes(StandardCharsets.UTF_8);
            for (int i = 0; i + 9 <= b.length; i++) {
                janelas.add(new String(b, i, 9, StandardCharsets.ISO_8859_1));
            }
        }
        int ficheiros = 0;
        int ocorrencias = 0;
        List<String> exemplos = new ArrayList<>();
        for (Replica rp : replicas) {
            List<Path> fs;
            try (Stream<Path> s = Files.walk(rp.dados())) {
                fs = s.filter(Files::isRegularFile).toList();
            }
            for (Path f : fs) {
                ficheiros++;
                byte[] b = Files.readAllBytes(f);
                for (int i = 0; i + 9 <= b.length; i++) {
                    String w = new String(b, i, 9, StandardCharsets.ISO_8859_1);
                    if (janelas.contains(w)) {
                        ocorrencias++;
                        if (exemplos.size() < 5) {
                            exemplos.add(f + " @" + i + ": \"" + w + "\"");
                        }
                    }
                }
            }
        }
        System.out.println(ficheiros + " ficheiros das réplicas analisados contra " + janelas.size()
                + " sequências de 9 bytes de " + finais.size() + " registos");
        System.out.println("Ocorrências de texto em claro: " + ocorrencias);
        exemplos.forEach(x -> System.out.println("  " + x));
    }

    // ================================================================
    // 6. Integridade
    // ================================================================

    void integridade() {
        titulo("6. Integridade");
        Map<String, int[]> porReplica = new TreeMap<>();
        Map<String, Long> primeira = new TreeMap<>();
        for (Evento e : eventos) {
            int col = switch (e.tipo()) {
                case "INTEGRIDADE" -> 0;
                case "POSSE_FALHOU" -> 1;
                case "INVENTARIO_FALTA" -> 2;
                default -> -1;
            };
            if (col < 0) {
                continue;
            }
            String[] p = e.detalhe().split(";");
            String rep = p.length > 1 ? p[1] : "?";
            porReplica.computeIfAbsent(rep, k -> new int[3])[col]++;
            primeira.putIfAbsent(rep, e.t());
        }
        System.out.printf("%-10s %12s %13s %17s %s%n", "réplica", "INTEGRIDADE", "POSSE_FALHOU", "INVENTARIO_FALTA",
                "primeira deteção");
        if (porReplica.isEmpty()) {
            System.out.println("(nenhum evento)");
        }
        porReplica.forEach((rep, c) -> System.out.printf("%-10s %12d %13d %17d %s%n", rep, c[0], c[1], c[2],
                hora(primeira.get(rep))));
    }
}
