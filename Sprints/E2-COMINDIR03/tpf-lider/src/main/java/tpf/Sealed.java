// Chunk selado: o que fica em selados/ (e, a partir do E2-03, nas réplicas).
//
//   selados/<chunkId>.bin   cifrado (AES-256-GCM, tag incluída)
//   selados/<chunkId>.hdr   keyVersion;saltB64;nonceB64
//
// Nenhum dos dois ficheiros tem texto dos registos nem a chave.

package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;

public record Sealed(String chunkId, int keyVersion, byte[] salt, byte[] nonce, byte[] cifrado) {

    /** Conteúdo do .hdr: keyVersion;salt;nonce (salt e nonce em Base64). */
    public String hdr() {
        return keyVersion + ";"
                + Base64.getEncoder().encodeToString(salt) + ";"
                + Base64.getEncoder().encodeToString(nonce);
    }

    public Path bin(Path pasta) {
        return pasta.resolve(chunkId + ".bin");
    }

    public Path hdr(Path pasta) {
        return pasta.resolve(chunkId + ".hdr");
    }

    /** Grava .hdr e depois .bin, ambos de forma atómica (temporário + ATOMIC_MOVE). */
    public void gravar(Path pasta) throws IOException {
        Ficheiros.escreverAtomico(hdr(pasta), hdr().getBytes(StandardCharsets.UTF_8));
        Ficheiros.escreverAtomico(bin(pasta), cifrado);
    }

    public static Sealed carregar(Path pasta, String chunkId) throws IOException {
        String[] h = Files.readString(pasta.resolve(chunkId + ".hdr"), StandardCharsets.UTF_8)
                .strip().split(";", -1);
        if (h.length != 3) {
            throw new IOException("hdr inválido em " + chunkId);
        }
        return new Sealed(chunkId, Integer.parseInt(h[0]),
                Base64.getDecoder().decode(h[1]), Base64.getDecoder().decode(h[2]),
                Files.readAllBytes(pasta.resolve(chunkId + ".bin")));
    }

    /** Verifica hash, versão e GCM (por esta ordem) e devolve o claro com padding. */
    public byte[] open(byte[] masterKey) {
        return ChunkCrypto.abrir(masterKey, this);
    }

    /** Abre e lê os registos (ignorando o padding). */
    public List<Registo> registos(byte[] masterKey) {
        return Chunk.ler(open(masterKey));
    }
}
