// Catálogo do líder: para cada chunk, onde estão as cópias confirmadas.
//
// Formato de catalogo.txt (uma linha por chunk):
//   chunkId;lsnDe;lsnAte;tamanho;replicas;estado
// replicas: ids separados por vírgulas (pode estar vazio).
// estado:   SELADO ou DURAVEL.
//
// O catálogo em claro fica só no líder. A partir do E2-04 é enviado às réplicas
// apenas como manifesto cifrado (paraManifesto + Manifesto.selar).
// Todos os métodos públicos são synchronized e cada alteração reescreve o
// ficheiro de forma atómica antes de devolver. Quem lê de fora recebe cópias,
// por isso nunca vê uma entrada a meio de uma atualização (por exemplo, de um ACK).

package tpf;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class Catalog {

    public enum EstadoChunk { SELADO, DURAVEL }

    /** Resultado de confirmar uma cópia. */
    public enum Confirmacao { NOVA_COPIA, PASSOU_A_DURAVEL, JA_EXISTIA, CHUNK_DESCONHECIDO }

    public static final class EntradaCatalogo {
        public final String chunkId;
        public final long lsnDe;
        public final long lsnAte;
        public final long tamanho;
        final Set<String> replicas = new LinkedHashSet<>();
        EstadoChunk estado = EstadoChunk.SELADO;

        public EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho) {
            this.chunkId = chunkId;
            this.lsnDe = lsnDe;
            this.lsnAte = lsnAte;
            this.tamanho = tamanho;
        }

        public EstadoChunk estado() {
            return estado;
        }

        public Set<String> replicas() {
            return Set.copyOf(replicas);
        }

        String linha() {
            return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";"
                    + String.join(",", replicas) + ";" + estado;
        }

        static EntradaCatalogo deLinha(String linha) {
            String[] p = linha.split(";", -1);
            if (p.length != 6) {
                throw new IllegalArgumentException("linha com " + p.length + " campos");
            }
            if (!Wire.chunkIdValido(p[0])) {
                throw new IllegalArgumentException("chunkId inválido");
            }
            EntradaCatalogo e = new EntradaCatalogo(p[0], Long.parseLong(p[1]),
                    Long.parseLong(p[2]), Long.parseLong(p[3]));
            if (!p[4].isEmpty()) {
                for (String r : p[4].split(",")) {
                    e.replicas.add(r);
                }
            }
            e.estado = EstadoChunk.valueOf(p[5]);
            return e;
        }

        /** Cópia para leitura fora do lock. */
        EntradaCatalogo copia() {
            EntradaCatalogo c = new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho);
            c.replicas.addAll(replicas);
            c.estado = estado;
            return c;
        }
    }

    private final Path ficheiro;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();
    /** Incrementa em cada alteração; o reconciliador usa-o para saber se o manifesto mudou. */
    private long geracao = 0;

    public Catalog(Path ficheiro) {
        this.ficheiro = ficheiro;
    }

    /** Carrega catalogo.txt no arranque do líder. */
    public synchronized void carregar() throws IOException {
        entradas.clear();
        if (!Files.exists(ficheiro)) {
            return;
        }
        int n = 0;
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            if (linha.isBlank()) {
                continue;
            }
            EntradaCatalogo e = EntradaCatalogo.deLinha(linha.strip());
            entradas.put(e.chunkId, e);
            n++;
        }
        Eventos.registar("CATALOGO carregado com " + n + " chunks");
    }

    /** Um chunk acabado de selar entra com estado SELADO e sem cópias. */
    public synchronized void adicionar(EntradaCatalogo e) {
        if (entradas.putIfAbsent(e.chunkId, e) == null) {
            alterado();
        }
    }

    /**
     * Acrescenta a réplica às cópias confirmadas do chunk. Se o número de cópias
     * cumprir max(W_MIN, ⌊R/2⌋+1), o chunk passa a DURAVEL.
     * A adição da réplica, a mudança de estado e a escrita do ficheiro acontecem
     * todas dentro do mesmo lock.
     */
    public synchronized Confirmacao confirmar(String chunkId, String replica) {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null) {
            return Confirmacao.CHUNK_DESCONHECIDO;
        }
        if (!e.replicas.add(replica)) {
            return Confirmacao.JA_EXISTIA;
        }
        Confirmacao r = Confirmacao.NOVA_COPIA;
        if (e.estado == EstadoChunk.SELADO && e.replicas.size() >= Wire.acksNecessarios()) {
            e.estado = EstadoChunk.DURAVEL;
            r = Confirmacao.PASSOU_A_DURAVEL;
        }
        alterado();
        return r;
    }

    /** Usado pelo reconciliador (INVENTARIO): regista uma cópia que já existe na réplica. */
    public synchronized Confirmacao adicionarReplica(String chunkId, String replica) {
        return confirmar(chunkId, replica);
    }

    /** Retira uma cópia (DELETE, POSSE_FALHOU, INTEGRIDADE ou falta no INVENTARIO). */
    public synchronized boolean removerReplica(String chunkId, String replica) {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null || !e.replicas.remove(replica)) {
            return false;
        }
        alterado();
        return true;
    }

    /** Chunks cujo intervalo de LSN interseta [lsnDe, lsnAte], ordenados por lsnDe. */
    public synchronized List<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        List<EntradaCatalogo> l = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) {
            if (e.lsnAte >= lsnDe && e.lsnDe <= lsnAte) {
                l.add(e.copia());
            }
        }
        l.sort(Comparator.comparingLong(e -> e.lsnDe));
        return l;
    }

    /**
     * Cópias confirmadas em réplicas não MORTA (VIVA ou SUSPEITA).
     * A cópia do conjunto é tirada com o lock do catálogo e o filtro é feito
     * depois, fora dele: o catálogo nunca segura o seu lock enquanto pede o do registry.
     * Com a Falha 4 (so-vivas), só contam as réplicas VIVA.
     */
    public Set<String> copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        Set<String> todas = copias(chunkId);
        Set<String> l = new LinkedHashSet<>();
        boolean soVivas = Wire.falha("so-vivas");
        for (String r : todas) {
            if (soVivas ? registry.viva(r) : registry.naoMorta(r)) {
                l.add(r);
            }
        }
        return l;
    }

    /** Chunks em que o catálogo diz que a réplica tem uma cópia. */
    public synchronized Set<String> chunksDe(String replica) {
        Set<String> s = new LinkedHashSet<>();
        for (EntradaCatalogo e : entradas.values()) {
            if (e.replicas.contains(replica)) {
                s.add(e.chunkId);
            }
        }
        return s;
    }

    public synchronized Set<String> copias(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? Set.of() : Set.copyOf(e.replicas);
    }

    public synchronized EntradaCatalogo entrada(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? null : e.copia();
    }

    public synchronized boolean contem(String chunkId) {
        return entradas.containsKey(chunkId);
    }

    public synchronized int tamanho() {
        return entradas.size();
    }

    public synchronized List<EntradaCatalogo> entradas() {
        List<EntradaCatalogo> l = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) {
            l.add(e.copia());
        }
        return l;
    }

    public synchronized long maiorLsn() {
        long m = 0;
        for (EntradaCatalogo e : entradas.values()) {
            m = Math.max(m, e.lsnAte);
        }
        return m;
    }

    public synchronized long geracao() {
        return geracao;
    }

    // ================================================================
    // Manifesto
    // ================================================================

    /**
     * Serializa o catálogo completo para o manifesto. Formato (UTF-8):
     *   TPF-CATALOGO;1;<nChunks>\n
     *   uma linha por chunk, igual às de catalogo.txt
     */
    public synchronized byte[] paraManifesto() {
        StringBuilder sb = new StringBuilder();
        sb.append("TPF-CATALOGO;1;").append(entradas.size()).append('\n');
        for (EntradaCatalogo e : entradas.values()) {
            sb.append(e.linha()).append('\n');
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** Substitui o catálogo pelo conteúdo de um manifesto (já autenticado) e grava-o. */
    public synchronized void deManifesto(byte[] dados) {
        String[] linhas = new String(dados, StandardCharsets.UTF_8).split("\n");
        String[] cab = linhas[0].split(";", -1);
        if (cab.length != 3 || !cab[0].equals("TPF-CATALOGO") || !cab[1].equals("1")) {
            throw new IllegalArgumentException("cabeçalho do catálogo inválido");
        }
        int n = Integer.parseInt(cab[2]);
        if (linhas.length - 1 < n) {
            throw new IllegalArgumentException("catálogo truncado");
        }
        Map<String, EntradaCatalogo> novas = new LinkedHashMap<>();
        for (int i = 1; i <= n; i++) {
            EntradaCatalogo e = EntradaCatalogo.deLinha(linhas[i]);
            novas.put(e.chunkId, e);
        }
        entradas.clear();
        entradas.putAll(novas);
        alterado();
    }

    // ================================================================
    // Persistência
    // ================================================================

    /** Reescreve catalogo.txt (temporário + ATOMIC_MOVE). */
    public synchronized void gravarAtomico() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) {
            sb.append(e.linha()).append('\n');
        }
        Ficheiros.escreverAtomico(ficheiro, sb.toString().getBytes(StandardCharsets.UTF_8));
    }

    // Chamado com o lock.
    private void alterado() {
        geracao++;
        try {
            gravarAtomico();
        } catch (IOException ex) {
            Eventos.registar("ERRO a gravar catálogo: " + ex.getMessage());
            throw new UncheckedIOException(ex);
        }
    }
}
