// Testes pedidos no E2-02 para ChunkCrypto.

package tpf;

import org.junit.jupiter.api.Test;

import java.security.SecureRandom;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ChunkCryptoTest {

    private static final SecureRandom RANDOM = new SecureRandom();

    private static byte[] aleatorio(int n) {
        byte[] b = new byte[n];
        RANDOM.nextBytes(b);
        return b;
    }

    private static byte[] claro() {
        Chunk c = new Chunk();
        c.adicionar(new Registo(1, 1000, "ana", "arquivo", "olá"));
        c.adicionar(new Registo(2, 2000, "rui", "arquivo", "segundo; com ponto e vírgula"));
        return c.serializar(4096);
    }

    @Test
    void idaEVolta() {
        byte[] mk = aleatorio(32);
        byte[] claro = claro();
        Sealed s = ChunkCrypto.selar(mk, claro);
        assertArrayEquals(claro, s.open(mk));
        assertEquals(ChunkCrypto.sha256Hex(s.cifrado()), s.chunkId());
        // cifrado = claro + tag de 16 bytes
        assertEquals(claro.length + 16, s.cifrado().length);
    }

    @Test
    void mesmoClaroDaIdsDiferentes() {
        byte[] mk = aleatorio(32);
        byte[] claro = claro();
        assertNotEquals(ChunkCrypto.selar(mk, claro).chunkId(), ChunkCrypto.selar(mk, claro).chunkId());
    }

    @Test
    void umByteAlteradoNoCifradoFalha() {
        byte[] mk = aleatorio(32);
        Sealed s = ChunkCrypto.selar(mk, claro());
        byte[] mexido = s.cifrado().clone();
        mexido[100] ^= 0x01;
        // Com o id original falha logo na verificação do hash...
        Sealed comIdOriginal = new Sealed(s.chunkId(), s.keyVersion(), s.salt(), s.nonce(), mexido);
        assertThrows(ChunkCrypto.ChunkInvalidoException.class, () -> comIdOriginal.open(mk));
        // ...e mesmo que o atacante recalcule o id, o GCM deteta a alteração.
        Sealed comIdRecalculado = new Sealed(ChunkCrypto.sha256Hex(mexido), s.keyVersion(),
                s.salt(), s.nonce(), mexido);
        assertThrows(ChunkCrypto.ChunkInvalidoException.class, () -> comIdRecalculado.open(mk));
    }

    @Test
    void saltDiferenteFalha() {
        byte[] mk = aleatorio(32);
        Sealed s = ChunkCrypto.selar(mk, claro());
        Sealed outro = new Sealed(s.chunkId(), s.keyVersion(), aleatorio(32), s.nonce(), s.cifrado());
        assertThrows(ChunkCrypto.ChunkInvalidoException.class, () -> outro.open(mk));
    }

    @Test
    void nonceDiferenteFalha() {
        byte[] mk = aleatorio(32);
        Sealed s = ChunkCrypto.selar(mk, claro());
        Sealed outro = new Sealed(s.chunkId(), s.keyVersion(), s.salt(), aleatorio(12), s.cifrado());
        assertThrows(ChunkCrypto.ChunkInvalidoException.class, () -> outro.open(mk));
    }

    @Test
    void keyVersionDiferenteFalha() {
        byte[] mk = aleatorio(32);
        Sealed s = ChunkCrypto.selar(mk, claro());
        Sealed outro = new Sealed(s.chunkId(), 2, s.salt(), s.nonce(), s.cifrado());
        assertThrows(ChunkCrypto.ChunkInvalidoException.class, () -> outro.open(mk));
    }

    @Test
    void masterKeyDiferenteFalha() {
        Sealed s = ChunkCrypto.selar(aleatorio(32), claro());
        assertThrows(ChunkCrypto.ChunkInvalidoException.class, () -> s.open(aleatorio(32)));
    }

    @Test
    void hkdfDeterministicoE32Bytes() {
        byte[] mk = aleatorio(32);
        byte[] salt = aleatorio(32);
        assertEquals(32, ChunkCrypto.hkdf(mk, salt).length);
        assertArrayEquals(ChunkCrypto.hkdf(mk, salt), ChunkCrypto.hkdf(mk, salt));
    }

    /** Vetor de teste do RFC 5869 (caso 1): os primeiros 32 bytes do OKM. */
    @Test
    void hkdfVetorRfc5869() {
        byte[] ikm = new byte[22];
        java.util.Arrays.fill(ikm, (byte) 0x0b);
        byte[] salt = java.util.HexFormat.of().parseHex("000102030405060708090a0b0c");
        byte[] info = java.util.HexFormat.of().parseHex("f0f1f2f3f4f5f6f7f8f9");
        byte[] okm = hkdfComInfo(ikm, salt, info);
        assertEquals("3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf",
                java.util.HexFormat.of().formatHex(okm));
    }

    // Mesmo algoritmo de ChunkCrypto.hkdf, com info configurável, só para o vetor do RFC.
    private static byte[] hkdfComInfo(byte[] ikm, byte[] salt, byte[] info) {
        try {
            javax.crypto.Mac m = javax.crypto.Mac.getInstance("HmacSHA256");
            m.init(new javax.crypto.spec.SecretKeySpec(salt, "HmacSHA256"));
            byte[] prk = m.doFinal(ikm);
            m.init(new javax.crypto.spec.SecretKeySpec(prk, "HmacSHA256"));
            m.update(info);
            m.update((byte) 1);
            return m.doFinal();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
