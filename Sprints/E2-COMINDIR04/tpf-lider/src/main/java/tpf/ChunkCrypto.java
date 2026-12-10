// Cifra e identificação dos chunks.
//
// Por chunk: salt (32 bytes) e nonce (12 bytes) aleatórios.
//   DEK = HKDF-SHA256(MK, salt, info = "tpf-chunk-v1"), 32 bytes
//         (extract: PRK = HMAC-SHA256(salt, MK);
//          expand de um bloco: DEK = HMAC-SHA256(PRK, info || 0x01))
//   cifrado = AES-256-GCM(DEK, nonce, aad, claroComPadding), tag de 128 bits
//   aad = "tpf-v1" || keyVersion (4 bytes, big-endian) || salt || nonce
//   chunkId = SHA-256(cifrado, incluindo a tag) em hexadecimal

package tpf;

import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.Set;

public final class ChunkCrypto {

    public static final int KEY_VERSION = 1;
    /** Versões de chave que este líder sabe abrir. */
    static final Set<Integer> VERSOES_VALIDAS = Set.of(KEY_VERSION);

    static final byte[] INFO = "tpf-chunk-v1".getBytes(StandardCharsets.US_ASCII);
    static final byte[] PREFIXO_AAD = "tpf-v1".getBytes(StandardCharsets.US_ASCII);
    static final int SALT_BYTES = 32;
    static final int NONCE_BYTES = 12;
    static final int TAG_BITS = 128;

    private static final SecureRandom RANDOM = new SecureRandom();

    private ChunkCrypto() {
    }

    /** Cifra o chunk (já com padding) com salt e nonce novos. */
    public static Sealed selar(byte[] masterKey, byte[] claroComPadding) {
        byte[] salt = new byte[SALT_BYTES];
        byte[] nonce = new byte[NONCE_BYTES];
        RANDOM.nextBytes(salt);
        if (!Wire.falha("nonce-zero")) {        // Falha 6: nonce fica a zeros
            RANDOM.nextBytes(nonce);
        }
        byte[] cifrado = gcm(Cipher.ENCRYPT_MODE, masterKey, KEY_VERSION, salt, nonce, claroComPadding);
        // Falha 2: id calculado sobre o texto em claro (nenhuma réplica o aceita,
        // e quem souber um texto candidato consegue confirmar se está guardado).
        String id = Wire.falha("id-claro") ? sha256Hex(claroComPadding) : sha256Hex(cifrado);
        return new Sealed(id, KEY_VERSION, salt, nonce, cifrado);
    }

    /**
     * Abre um chunk selado. Verifica, por esta ordem:
     *  1. SHA-256 do conteúdo igual ao id;
     *  2. keyVersion válida;
     *  3. autenticação GCM.
     * Qualquer falha lança ChunkInvalidoException.
     */
    public static byte[] abrir(byte[] masterKey, Sealed s) {
        // (1) hash ANTES de decifrar: um conteúdo trocado nem chega ao AES-GCM.
        if (!sha256Hex(s.cifrado()).equals(s.chunkId())) {
            throw new ChunkInvalidoException("hash do conteúdo diferente do id " + s.chunkId());
        }
        if (!VERSOES_VALIDAS.contains(s.keyVersion())) {
            throw new ChunkInvalidoException("keyVersion desconhecida: " + s.keyVersion());
        }
        return gcm(Cipher.DECRYPT_MODE, masterKey, s.keyVersion(), s.salt(), s.nonce(), s.cifrado());
    }

    /** HKDF-SHA256 com extract e um único bloco de expand (32 bytes). */
    static byte[] hkdf(byte[] masterKey, byte[] salt) {
        try {
            Mac extract = Mac.getInstance("HmacSHA256");
            extract.init(new SecretKeySpec(salt, "HmacSHA256"));
            byte[] prk = extract.doFinal(masterKey);

            Mac expand = Mac.getInstance("HmacSHA256");
            expand.init(new SecretKeySpec(prk, "HmacSHA256"));
            expand.update(INFO);
            expand.update((byte) 0x01);
            return expand.doFinal(); // 32 bytes
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    static byte[] aad(int keyVersion, byte[] salt, byte[] nonce) {
        return ByteBuffer.allocate(PREFIXO_AAD.length + 4 + salt.length + nonce.length)
                .put(PREFIXO_AAD)
                .putInt(keyVersion)
                .put(salt)
                .put(nonce)
                .array();
    }

    private static byte[] gcm(int modo, byte[] masterKey, int keyVersion, byte[] salt,
                              byte[] nonce, byte[] dados) {
        try {
            Cipher c = Cipher.getInstance("AES/GCM/NoPadding");
            c.init(modo, new SecretKeySpec(hkdf(masterKey, salt), "AES"),
                    new GCMParameterSpec(TAG_BITS, nonce));
            c.updateAAD(aad(keyVersion, salt, nonce));
            return c.doFinal(dados);
        } catch (AEADBadTagException e) {
            throw new ChunkInvalidoException("autenticação GCM falhou", e);
        } catch (GeneralSecurityException e) {
            throw new ChunkInvalidoException("erro de cifra: " + e.getMessage(), e);
        }
    }

    public static String sha256Hex(byte[] dados) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(dados));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Lê master.key; se não existir, cria-a com 32 bytes de SecureRandom e
     * permissões só do dono. Se existir com outro tamanho, recusa arrancar.
     */
    public static byte[] lerOuCriarMasterKey(Path f) throws IOException {
        if (Files.exists(f)) {
            byte[] k = Files.readAllBytes(f);
            if (k.length != 32) {
                throw new IOException(f + " tem " + k.length + " bytes (devia ter 32): o líder não arranca");
            }
            return k;
        }
        byte[] k = new byte[32];
        RANDOM.nextBytes(k);
        Ficheiros.escreverAtomico(f, k);
        Ficheiros.soDono(f);
        Eventos.registar("MASTER-KEY criada em " + f);
        return k;
    }

    /** Falha ao abrir um chunk (hash, versão ou GCM). */
    public static class ChunkInvalidoException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public ChunkInvalidoException(String msg) {
            super(msg);
        }

        public ChunkInvalidoException(String msg, Throwable causa) {
            super(msg, causa);
        }
    }
}
