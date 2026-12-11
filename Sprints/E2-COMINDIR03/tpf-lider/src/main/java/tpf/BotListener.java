// Tratamento dos eventos recebidos do Discord

package tpf;

import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;

import java.io.IOException;

// Facilita o tratamento de eventos com JDA
public class BotListener extends ListenerAdapter {

    private final Lider lider;

    public BotListener(Lider lider) {
        this.lider = lider;
    }

    @Override
    // event contem informação de quem executou, qual comando, em que servidor etc
    public void onSlashCommandInteraction(SlashCommandInteractionEvent event) {

        // Devolve o nome do comando
        switch (event.getName()) {

            // /registar <texto>
            case "registar" -> {
                String texto = event.getOption("texto").getAsString();

                if (texto.isBlank()) {
                    event.reply("O texto não pode estar vazio.")
                            // resposta privada
                            .setEphemeral(true)
                            .queue();
                    return;
                }

                try {
                    long lsn = lider.arquivo.registar(
                            event.getUser().getName(), event.getChannel().getName(), texto);
                    event.reply("Registado com LSN " + lsn + ".").queue();
                } catch (IOException e) {
                    event.reply("Erro a registar: " + e.getMessage())
                            .setEphemeral(true)
                            .queue();
                }
            }

            // /estado
            case "estado" -> {
                String texto = lider.textoEstado();
                // Limite de 2000 caracteres por mensagem no Discord
                if (texto.length() > 1990) {
                    texto = texto.substring(0, 1980) + "\n(...)";
                }
                event.reply(texto).queue();
            }

            // /config r <n>
            // Apenas admin-arquivo
            case "config" -> {
                if (!isAdmin(event)) {
                    event.reply(
                                    "Sem permissão: é necessário o cargo admin-arquivo."
                            )
                            .setEphemeral(true)
                            .queue();
                    return;
                }

                long r = event.getOption("r").getAsLong();

                if (r <= 0) {
                    event.reply(
                                    "Argumento inválido: r deve ser superior a 0."
                            )
                            .setEphemeral(true)
                            .queue();
                    return;
                }

                event.reply(
                        "/config recebido: r=" + r +
                                " — ainda não implementado"
                ).queue();
            }

            // /recuperar <de> <ate>
            case "recuperar" -> {
                long de = event.getOption("de").getAsLong();
                long ate = event.getOption("ate").getAsLong();

                if (de < 0 || ate < de) {
                    event.reply(
                                    "Argumentos inválidos: deve verificar-se 0 <= de <= ate."
                            )
                            .setEphemeral(true)
                            .queue();
                    return;
                }

                event.reply(
                        "/recuperar recebido: de=" + de +
                                ", ate=" + ate +
                                " — ainda não implementado"
                ).queue();
            }

            // /replica-token
            // Apenas admin-arquivo
            case "replica-token" -> {
                if (!isAdmin(event)) {
                    event.reply(
                                    "Sem permissão: é necessário o cargo admin-arquivo."
                            )
                            .setEphemeral(true)
                            .queue();
                    return;
                }

                String token = lider.hub.gerarToken();
                // Efémera: só quem executou o comando vê o token.
                event.reply(
                                "Token de uso único (válido " + (Wire.TOKEN_VALIDADE_MS / 60000)
                                        + " min):\n`" + token + "`\n"
                                        + "Arranque: `java tpf.ReplicaService <id> ws://<lider>:"
                                        + Wire.PORTO + " <quotaBytes> " + token + "`"
                        )
                        .setEphemeral(true)
                        .queue();
            }

            // /replica-remover <id>
            // Apenas admin-arquivo
            case "replica-remover" -> {
                if (!isAdmin(event)) {
                    event.reply(
                                    "Sem permissão: é necessário o cargo admin-arquivo."
                            )
                            .setEphemeral(true)
                            .queue();
                    return;
                }

                String id = event.getOption("id").getAsString();

                if (id.isBlank()) {
                    event.reply(
                                    "Argumento inválido: o id não pode estar vazio."
                            )
                            .setEphemeral(true)
                            .queue();
                    return;
                }

                try {
                    boolean existia = lider.removerReplica(id);
                    event.reply(existia
                            ? "Réplica " + id + " removida: chave revogada, ligação fechada e "
                              + "excluída da colocação. As cópias que tinha serão tratadas no próximo sprint."
                            : "Não existe nenhuma réplica registada com o id " + id + "."
                    ).queue();
                } catch (IOException e) {
                    event.reply("Erro a remover a réplica: " + e.getMessage())
                            .setEphemeral(true)
                            .queue();
                }
            }

            // /rajada <n> <intervaloMs>
            // Apenas admin-arquivo
            case "rajada" -> {
                if (!isAdmin(event)) {
                    event.reply(
                                    "Sem permissão: é necessário o cargo admin-arquivo."
                            )
                            .setEphemeral(true)
                            .queue();
                    return;
                }

                long n = event.getOption("n").getAsLong();
                long intervaloMs = event.getOption("intervaloms").getAsLong();

                if (n <= 0 || intervaloMs < 0) {
                    event.reply(
                                    "Argumentos inválidos: n deve ser > 0 e intervaloMs >= 0."
                            )
                            .setEphemeral(true)
                            .queue();
                    return;
                }

                // Mesmo método que /registar e #arquivo, numa thread própria.
                lider.iniciarRajada(event.getUser().getName(),
                        event.getChannel().getName(), n, intervaloMs);

                event.reply(
                        "Rajada iniciada: " + n + " registos, um a cada " + intervaloMs + " ms."
                ).queue();
            }

            default ->
                    event.reply("Comando desconhecido.")
                            .setEphemeral(true)
                            .queue();
        }
    }

    /**
     * Verifica se o utilizador que executou o comando
     * possui o cargo "admin-arquivo".
     */
    private boolean isAdmin(SlashCommandInteractionEvent event) {

        // Se o comando não tiver sido executado por um membro
        // de um servidor, não pode ser considerado administrador.
        if (event.getMember() == null) {
            return false;
        }

        return event.getMember()
                .getRoles()
                .stream()
                .anyMatch(role ->
                        role.getName().equals("admin-arquivo")
                );
    }

    @Override
    public void onMessageReceived(MessageReceivedEvent event) {

        // Ignora mensagens enviadas por bots
        if (event.getAuthor().isBot()) {
            return;
        }

        // Ignora mensagens que não tenham sido enviadas num servidor
        if (!event.isFromGuild()) {
            return;
        }

        // Ignora mensagens enviadas fora do canal #arquivo
        if (!event.getChannel().getName().equals("arquivo")) {
            return;
        }

        String texto = event.getMessage().getContentRaw();

        // Mesmo caminho que /registar: registos.log com fsync antes de confirmar.
        try {
            long lsn = lider.arquivo.registar(
                    event.getAuthor().getName(), event.getChannel().getName(), texto);
            event.getMessage().reply("Registado com LSN " + lsn + ".").queue();
        } catch (IOException e) {
            Eventos.registar("ERRO a registar mensagem de #arquivo: " + e.getMessage());
        }
    }
}