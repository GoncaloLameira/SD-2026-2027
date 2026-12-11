// Desafios de posse pré-calculados pelo líder.
//
// No momento da selagem (quando o líder ainda tem os bytes cifrados), são gerados
// DESAFIOS_POR_CHUNK desafios por chunk, cada um sobre um intervalo aleatório de
// DESAFIO_BYTES bytes do .bin e com um nonce aleatório de 16 bytes:
//   esperado = SHA-256(nonce || bin[inicio .. inicio+comprimento))
//
// desafios.txt (uma linha por desafio ainda não usado):
//   chunkId;inicio;comprimento;nonceB64;esperado
//
// Cada desafio é usado uma única vez: ao ser usado sai do ficheiro (reescrita atómica).
// Assim a resposta nunca pode ser decorada por uma réplica que tenha visto o desafio antes.

package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Deque;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class Desafios {

    public record Desafio(String chunkId, long inicio, int comprimento, byte[] nonce, String esperado) {
        String linha() {
            return chunkId + ";" + inicio + ";" + comprimento + ";"
                    + Base64.getEncoder().encodeToString(nonce) + ";" + esperado;
        }

        static Desafio deLinha(String l) {
            String[] p = l.split(";", -1);
            if (p.length != 5) {
                throw new IllegalArgumentException("linha de desafio com " + p.length + " campos");
            }
            return new Desafio(p[0], Long.parseLong(p[1]), Integer.parseInt(p[2]),
                    Base64.getDecoder().decode(p[3]), p[4]);
        }
    }

    private static final SecureRandom RANDOM = new SecureRandom();

    private final Path ficheiro;
    private final Map<String, Deque<Desafio>> porChunk = new LinkedHashMap<>();

    public Desafios(Path ficheiro) {
        this.ficheiro = ficheiro;
    }

    public synchronized void carregar() throws IOException {
        porChunk.clear();
        if (!Files.exists(ficheiro)) {
            return;
        }
        for (String l : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            if (!l.isBlank()) {
                Desafio d = Desafio.deLinha(l.strip());
                porChunk.computeIfAbsent(d.chunkId(), k -> new ArrayDeque<>()).add(d);
            }
        }
    }

    /** Gera DESAFIOS_POR_CHUNK desafios novos para o chunk e acrescenta-os ao ficheiro. */
    public synchronized void gerar(String chunkId, byte[] bin) {
        Deque<Desafio> q = porChunk.computeIfAbsent(chunkId, k -> new ArrayDeque<>());
        int comp = Math.min(Wire.DESAFIO_BYTES, bin.length);
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            int inicio = bin.length == comp ? 0 : RANDOM.nextInt(bin.length - comp + 1);
            byte[] nonce = new byte[16];
            RANDOM.nextBytes(nonce);
            q.add(new Desafio(chunkId, inicio, comp, nonce, resposta(nonce, bin, inicio, comp)));
        }
        gravar();
    }

    /** Retira (e marca como usado) um desafio do chunk; null se já não houver nenhum. */
    public synchronized Desafio usar(String chunkId) {
        Deque<Desafio> q = porChunk.get(chunkId);
        if (q == null || q.isEmpty()) {
            return null;
        }
        Desafio d = q.poll();
        if (q.isEmpty()) {
            porChunk.remove(chunkId);
        }
        gravar();
        return d;
    }

    public synchronized boolean temDesafios(String chunkId) {
        Deque<Desafio> q = porChunk.get(chunkId);
        return q != null && !q.isEmpty();
    }

    public synchronized int total() {
        int n = 0;
        for (Deque<Desafio> q : porChunk.values()) {
            n += q.size();
        }
        return n;
    }

    /** SHA-256(nonce || bytes[inicio .. inicio+comprimento)) em hexadecimal. */
    public static String resposta(byte[] nonce, byte[] bin, int inicio, int comprimento) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(nonce);
            md.update(bin, inicio, comprimento);
            return HexFormat.of().formatHex(md.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    // Chamado com o lock.
    private void gravar() {
        List<String> linhas = new ArrayList<>();
        for (Deque<Desafio> q : porChunk.values()) {
            for (Desafio d : q) {
                linhas.add(d.linha());
            }
        }
        try {
            Ficheiros.escreverAtomico(ficheiro,
                    (String.join("\n", linhas) + (linhas.isEmpty() ? "" : "\n")).getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            Eventos.registar("ERRO a gravar desafios: " + e.getMessage());
        }
    }
}
