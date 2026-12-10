// Manifesto: cópia cifrada e versionada do catálogo, guardada pelas réplicas.
//
// Conteúdo em claro (antes de cifrar):
//   TPF-MANIFESTO;1;<versao>;<comprimento>\n   cabeçalho
//   <comprimento> bytes de Catalog.paraManifesto()
//   zeros até um múltiplo de PAD_BYTES (esconde o tamanho exato do catálogo)
//
// Cifra: a mesma dos chunks (ChunkCrypto: HKDF com salt novo, AES-256-GCM, mesmo aad).
// chunkId do manifesto = SHA-256 do texto cifrado.
//
// A versão vai em claro na mensagem MANIFESTO (as réplicas precisam dela para guardar
// só a mais alta) e também dentro do texto cifrado. Ao abrir, o líder exige que as
// duas coincidam: uma réplica não consegue pegar num manifesto antigo e anunciá-lo
// com um número de versão maior, porque teria de alterar o texto cifrado e o GCM falharia.

package tpf;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public final class Manifesto {

    private Manifesto() {
    }

    /** Manifesto aberto: versão autenticada e bytes do catálogo. */
    public record Aberto(long versao, byte[] catalogo) {
    }

    public static Wire.Manifesto selar(byte[] masterKey, long versao, byte[] catalogo) {
        byte[] cab = ("TPF-MANIFESTO;1;" + versao + ";" + catalogo.length + "\n")
                .getBytes(StandardCharsets.UTF_8);
        byte[] claro = new byte[cab.length + catalogo.length];
        System.arraycopy(cab, 0, claro, 0, cab.length);
        System.arraycopy(catalogo, 0, claro, cab.length, catalogo.length);
        int pad = Wire.PAD_BYTES;
        claro = Arrays.copyOf(claro, ((claro.length + pad - 1) / pad) * pad);

        Sealed s = ChunkCrypto.selar(masterKey, claro);
        return new Wire.Manifesto(versao, s.chunkId(), s.keyVersion(), s.salt(), s.nonce(), s.cifrado());
    }

    /**
     * Verifica e abre um manifesto recebido de uma réplica:
     *  1. SHA-256(dados) = chunkId, ANTES de decifrar;
     *  2. versão de chave, aad e tag GCM (ChunkCrypto.abrir);
     *  3. versão dentro do texto cifrado = versão anunciada.
     * Lança ChunkCrypto.ChunkInvalidoException se alguma verificação falhar.
     */
    public static Aberto abrir(byte[] masterKey, Wire.Manifesto m) {
        if (!ChunkCrypto.sha256Hex(m.dados()).equals(m.chunkId())) {
            throw new ChunkCrypto.ChunkInvalidoException("hash do manifesto diferente do id");
        }
        byte[] claro = ChunkCrypto.abrir(masterKey,
                new Sealed(m.chunkId(), m.versaoChave(), m.salt(), m.nonce(), m.dados()));

        int fim = 0;
        while (fim < claro.length && claro[fim] != '\n') {
            fim++;
        }
        String[] cab = new String(claro, 0, fim, StandardCharsets.UTF_8).split(";", -1);
        if (cab.length != 4 || !cab[0].equals("TPF-MANIFESTO") || !cab[1].equals("1")) {
            throw new ChunkCrypto.ChunkInvalidoException("cabeçalho do manifesto inválido");
        }
        long versao = Long.parseLong(cab[2]);
        int comprimento = Integer.parseInt(cab[3]);
        if (versao != m.versao()) {
            throw new ChunkCrypto.ChunkInvalidoException("versão anunciada " + m.versao()
                    + " diferente da versão cifrada " + versao);
        }
        if (comprimento < 0 || fim + 1 + comprimento > claro.length) {
            throw new ChunkCrypto.ChunkInvalidoException("comprimento do catálogo inválido");
        }
        return new Aberto(versao, Arrays.copyOfRange(claro, fim + 1, fim + 1 + comprimento));
    }
}
