// Utilitários de escrita atómica e permissões.

package tpf;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;

public final class Ficheiros {

    private Ficheiros() {
    }

    /**
     * Escreve o conteúdo num ficheiro temporário na mesma pasta e depois
     * substitui o destino com ATOMIC_MOVE. Quem ler o ficheiro vê a versão
     * antiga ou a nova, nunca uma escrita a meio.
     */
    public static void escreverAtomico(Path destino, byte[] conteudo) throws IOException {
        Path pasta = destino.toAbsolutePath().getParent();
        Files.createDirectories(pasta);
        Path tmp = Files.createTempFile(pasta, destino.getFileName().toString(), ".tmp");
        try {
            Files.write(tmp, conteudo);
            try {
                Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                // Não deve acontecer porque o temporário está na mesma pasta.
                throw new IOException("O sistema de ficheiros não suporta ATOMIC_MOVE", e);
            }
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    /** Deixa o ficheiro só com leitura e escrita para o dono (rw-------), quando o SO o permite. */
    public static void soDono(Path p) {
        try {
            Files.setPosixFilePermissions(p, PosixFilePermissions.fromString("rw-------"));
        } catch (UnsupportedOperationException | IOException e) {
            // Windows: não há permissões POSIX. Fica com as permissões por omissão.
        }
    }
}
