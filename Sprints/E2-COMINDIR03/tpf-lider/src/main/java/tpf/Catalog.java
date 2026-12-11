// Catálogo do líder: para cada chunk, onde estão as cópias confirmadas.
//
// Formato de catalogo.txt (uma linha por chunk):
//   chunkId;lsnDe;lsnAte;tamanho;replicas;estado
// replicas: ids separados por vírgulas (pode estar vazio).
// estado:   SELADO ou DURAVEL.
//
// O catálogo fica só no líder; nunca é enviado às réplicas.
// Todos os métodos públicos são synchronized e cada alteração reescreve o
// ficheiro de forma atómica antes de devolver.

package tpf;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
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
            gravarAtomicoOuFalhar();
        }
    }

    /**
     * Acrescenta a réplica às cópias confirmadas do chunk. Se o número de cópias
     * cumprir max(W_MIN, ⌊R/2⌋+1), o chunk passa a DURAVEL.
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
        gravarAtomicoOuFalhar();
        return r;
    }

    public synchronized Set<String> copias(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? Set.of() : Set.copyOf(e.replicas);
    }

    public synchronized boolean contem(String chunkId) {
        return entradas.containsKey(chunkId);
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

    /** Reescreve catalogo.txt (temporário + ATOMIC_MOVE). */
    public synchronized void gravarAtomico() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) {
            sb.append(e.linha()).append('\n');
        }
        Ficheiros.escreverAtomico(ficheiro, sb.toString().getBytes(StandardCharsets.UTF_8));
    }

    private void gravarAtomicoOuFalhar() {
        try {
            gravarAtomico();
        } catch (IOException ex) {
            Eventos.registar("ERRO a gravar catálogo: " + ex.getMessage());
            throw new UncheckedIOException(ex);
        }
    }
}
