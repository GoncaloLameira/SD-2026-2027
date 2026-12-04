// Chunk aberto: acumula registos até ser selado.
//
// Formato binário (antes de cifrar), big-endian:
//
//   offset  tamanho  campo
//   0       4        magic "TPFC"
//   4       1        versão do formato (1)
//   5       4        n = número de registos (int32)
//   9       ...      n registos, cada um:
//                      lsn        int64
//                      instante   int64 (ms desde 1970)
//                      autor      uint16 comprimento + bytes UTF-8
//                      canal      uint16 comprimento + bytes UTF-8
//                      texto      int32  comprimento + bytes UTF-8
//   ...     ...      padding com zeros até um múltiplo de PAD_BYTES
//
// O leitor (ler) lê o magic, a versão e os n registos e ignora o resto,
// por isso o padding nunca é confundido com dados.

package tpf;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class Chunk {

    static final byte[] MAGIC = {'T', 'P', 'F', 'C'};
    static final byte VERSAO = 1;
    static final int CABECALHO = 4 + 1 + 4;

    private final List<Registo> registos = new ArrayList<>();
    private int tamanho = CABECALHO; // bytes serializados, sem padding

    /** Acrescenta um registo. Um chunk selado não é alterado: o Arquivo abre um novo. */
    public void adicionar(Registo r) {
        registos.add(r);
        tamanho += tamanhoDe(r);
    }

    public boolean vazio() {
        return registos.isEmpty();
    }

    public int numRegistos() {
        return registos.size();
    }

    /** Tamanho serializado sem padding. */
    public int tamanho() {
        return tamanho;
    }

    /** Atingiu CHUNK_MAX_BYTES: o registo que ultrapassa o limite provoca a selagem. */
    public boolean cheio() {
        return tamanho >= Wire.CHUNK_MAX_BYTES;
    }

    public long lsnDe() {
        return registos.get(0).lsn();
    }

    public long lsnAte() {
        return registos.get(registos.size() - 1).lsn();
    }

    public List<Registo> registos() {
        return List.copyOf(registos);
    }

    /** Serializa os registos e acrescenta padding até um múltiplo de padBytes. */
    public byte[] serializar(int padBytes) {
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream(tamanho + padBytes);
            DataOutputStream out = new DataOutputStream(bos);
            out.write(MAGIC);
            out.writeByte(VERSAO);
            out.writeInt(registos.size());
            for (Registo r : registos) {
                out.writeLong(r.lsn());
                out.writeLong(r.instante());
                escreverCurto(out, r.autor());
                escreverCurto(out, r.canal());
                byte[] t = r.texto().getBytes(StandardCharsets.UTF_8);
                out.writeInt(t.length);
                out.write(t);
            }
            out.flush();
            byte[] dados = bos.toByteArray();
            int comPadding = ((dados.length + padBytes - 1) / padBytes) * padBytes;
            return Arrays.copyOf(dados, comPadding); // copyOf preenche com zeros
        } catch (IOException e) {
            throw new UncheckedIOException(e); // não acontece com ByteArrayOutputStream
        }
    }

    /** Leitor inverso: reconstrói os registos e ignora o padding. */
    public static List<Registo> ler(byte[] dados) {
        try {
            ByteBuffer b = ByteBuffer.wrap(dados);
            byte[] magic = new byte[4];
            b.get(magic);
            if (!Arrays.equals(magic, MAGIC)) {
                throw new IllegalArgumentException("magic inválido");
            }
            byte versao = b.get();
            if (versao != VERSAO) {
                throw new IllegalArgumentException("versão de formato desconhecida: " + versao);
            }
            int n = b.getInt();
            if (n < 0) {
                throw new IllegalArgumentException("número de registos negativo");
            }
            List<Registo> lista = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                long lsn = b.getLong();
                long instante = b.getLong();
                String autor = lerTexto(b, Short.toUnsignedInt(b.getShort()));
                String canal = lerTexto(b, Short.toUnsignedInt(b.getShort()));
                String texto = lerTexto(b, b.getInt());
                lista.add(new Registo(lsn, instante, autor, canal, texto));
            }
            return lista;
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("chunk truncado", e);
        }
    }

    // ------------------------------------------------------------------

    private static int tamanhoDe(Registo r) {
        return 8 + 8
                + 2 + bytesCurtos(r.autor()).length
                + 2 + bytesCurtos(r.canal()).length
                + 4 + r.texto().getBytes(StandardCharsets.UTF_8).length;
    }

    /** autor e canal são cortados a 65535 bytes para caberem no comprimento uint16. */
    private static byte[] bytesCurtos(String s) {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        return b.length <= 0xFFFF ? b : Arrays.copyOf(b, 0xFFFF);
    }

    private static void escreverCurto(DataOutputStream out, String s) throws IOException {
        byte[] b = bytesCurtos(s);
        out.writeShort(b.length);
        out.write(b);
    }

    private static String lerTexto(ByteBuffer b, int n) {
        if (n < 0 || n > b.remaining()) {
            throw new IllegalArgumentException("comprimento inválido: " + n);
        }
        byte[] t = new byte[n];
        b.get(t);
        return new String(t, StandardCharsets.UTF_8);
    }
}
