/*
 * cliente_teste.c — Envia requisições SQL ao servidor via FIFO
 *
 * Uso:
 *   ./cliente_teste                  → executa bateria de testes automática
 *   ./cliente_teste "INSERT id=99 nome='Teste'"  → envia uma requisição
 */

#include "banco.h"

static void enviar(const char *req)
{
    int fd = open(FIFO_REQ, O_WRONLY);
    if (fd < 0) {
        fprintf(stderr, "[Cliente] Erro ao abrir FIFO. Servidor está rodando?\n");
        return;
    }
    char buf[REQ_LEN + 2];
    snprintf(buf, sizeof(buf), "%s\n", req);
    write(fd, buf, strlen(buf));
    close(fd);
    printf("[Cliente] Enviado: %s\n", req);
    usleep(100000);   /* pequena pausa para o servidor processar */
}

int main(int argc, char *argv[])
{
    if (argc > 1) {
        /* modo manual */
        enviar(argv[1]);
        return 0;
    }

    /* ── Bateria de testes automática ── */
    printf("╔════════════════════════════════════════╗\n");
    printf("║    Cliente de Teste - Banco Simulado   ║\n");
    printf("╚════════════════════════════════════════╝\n\n");

    /* Insere registros */
    enviar("INSERT id=1 nome='Alice'");
    enviar("INSERT id=2 nome='Bob'");
    enviar("INSERT id=3 nome='Carlos'");
    enviar("INSERT id=4 nome='Diana'");
    enviar("INSERT id=5 nome='Eduardo'");

    /* Tenta inserir duplicata */
    enviar("INSERT id=2 nome='Duplicado'");

    /* Seleciona um registro */
    enviar("SELECT nome WHERE id=3");

    /* Lista tudo */
    enviar("SELECT *");

    /* Atualiza */
    enviar("UPDATE SET nome='Roberto' WHERE id=2");

    /* Confirma update */
    enviar("SELECT nome WHERE id=2");

    /* Deleta */
    enviar("DELETE WHERE id=4");

    /* Confirma delete */
    enviar("SELECT *");

    /* Teste de sintaxe inválida */
    enviar("DROP TABLE registros");

    /* Encerra o servidor */
    enviar("SAIR");

    printf("\n[Cliente] Todos os testes enviados.\n");
    return 0;
}
