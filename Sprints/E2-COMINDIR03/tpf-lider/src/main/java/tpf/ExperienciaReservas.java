// Verifica que reserveAndChoose é atómica: 200 threads tentam ao mesmo tempo
// reservar espaço numa réplica que só tem lugar para 5 chunks.
// Uso: java tpf.ExperienciaReservas

package tpf;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

public class ExperienciaReservas {

    public static void main(String[] args) throws Exception {
        Eventos.usarFicheiro(Path.of("eventos-experiencia.txt"));
        ReplicaRegistry reg = new ReplicaRegistry();
        long tamanho = 10_000;
        // Só cabem 5 chunks respeitando livre >= tamanho + MARGEM_BYTES.
        long quota = Wire.MARGEM_BYTES + 5 * tamanho;
        reg.onHeartbeat("r1", 0, quota, System.currentTimeMillis());

        ExecutorService ex = Executors.newFixedThreadPool(16);
        AtomicInteger aceites = new AtomicInteger();
        CountDownLatch partida = new CountDownLatch(1);
        List<Future<?>> fs = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            final int k = i;
            fs.add(ex.submit(() -> {
                partida.await();
                if (!reg.reserveAndChoose("c" + k, tamanho, 1, Set.of()).isEmpty()) {
                    aceites.incrementAndGet();
                }
                return null;
            }));
        }
        partida.countDown();
        for (Future<?> f : fs) {
            f.get();
        }
        ex.shutdown();
        System.out.println("reservas aceites = " + aceites.get() + " (esperado 5), livre = " + reg.livre("r1"));

        // Os ACK passam as reservas a usados: o espaço livre não volta a crescer.
        for (int i = 0; i < aceites.get(); i++) {
            reg.confirmarReserva("r1", tamanho);
        }
        System.out.println("depois dos ACK: reservados = " + reg.reservados("r1")
                + ", livre = " + reg.livre("r1")
                + ", nova escolha = " + reg.reserveAndChoose("z", tamanho, 1, Set.of()));
    }
}
