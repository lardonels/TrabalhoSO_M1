/*
 * servidor.c — Gerenciador de Banco de Dados Simulado
 *
 * Fluxo:
 *   1. Cria FIFOs de requisição e resposta.
 *   2. Inicializa o banco em memória e o pool de NUM_THREADS threads.
 *   3. Thread principal (leitora) lê requisições do FIFO e empurra na fila.
 *   4. Worker threads consomem a fila, processam e escrevem resposta no FIFO_RESP.
 *   5. Mutex protege INSERT/DELETE/UPDATE; RWLock permite SELECT paralelo.
 */

#include "banco.h"

/* ══════════════════════════════════════════
   Variáveis globais compartilhadas
   ══════════════════════════════════════════ */
static BancoDados     banco;
static FilaRequisicoes fila;

/* ──────────────────────────────────────────
   Utilitários
   ────────────────────────────────────────── */
void log_msg(const char *msg)
{
    FILE *f = fopen(LOG_FILE, "a");
    if (!f) return;

    time_t t = time(NULL);
    struct tm *tm_info = localtime(&t);
    char ts[32];
    strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", tm_info);

    fprintf(f, "[%s] [tid=%lu] %s\n", ts, (unsigned long)pthread_self(), msg);
    fclose(f);
}

/* ──────────────────────────────────────────
   Banco: init
   ────────────────────────────────────────── */
void banco_init(BancoDados *bd)
{
    memset(bd->tabela, 0, sizeof(bd->tabela));
    bd->total = 0;
    pthread_mutex_init(&bd->mutex, NULL);
    pthread_rwlock_init(&bd->rwlock, NULL);
    log_msg("Banco inicializado.");
}

/* ──────────────────────────────────────────
   Fila: init / push / pop
   ────────────────────────────────────────── */
void fila_init(FilaRequisicoes *fila)
{
    fila->cabeca   = 0;
    fila->cauda    = 0;
    fila->count    = 0;
    fila->encerrar = 0;
    pthread_mutex_init(&fila->mutex, NULL);
    pthread_cond_init (&fila->nao_vazia, NULL);
    pthread_cond_init (&fila->nao_cheia, NULL);
}

/* Produtor: thread leitora empurra requisições */
void fila_push(FilaRequisicoes *fila, const char *req)
{
    pthread_mutex_lock(&fila->mutex);
    while (fila->count == FILA_SIZE && !fila->encerrar)
        pthread_cond_wait(&fila->nao_cheia, &fila->mutex);

    if (!fila->encerrar) {
        strncpy(fila->itens[fila->cauda], req, REQ_LEN - 1);
        fila->cauda = (fila->cauda + 1) % FILA_SIZE;
        fila->count++;
        pthread_cond_signal(&fila->nao_vazia);
    }
    pthread_mutex_unlock(&fila->mutex);
}

/* Consumidor: worker threads retiram requisições */
void fila_pop(FilaRequisicoes *fila, char *req)
{
    pthread_mutex_lock(&fila->mutex);
    while (fila->count == 0 && !fila->encerrar)
        pthread_cond_wait(&fila->nao_vazia, &fila->mutex);

    if (fila->count > 0) {
        strncpy(req, fila->itens[fila->cabeca], REQ_LEN - 1);
        fila->cabeca = (fila->cabeca + 1) % FILA_SIZE;
        fila->count--;
        pthread_cond_signal(&fila->nao_cheia);
    } else {
        req[0] = '\0';   /* fila vazia + encerrar */
    }
    pthread_mutex_unlock(&fila->mutex);
}

/* ══════════════════════════════════════════
   Operações do banco
   ══════════════════════════════════════════ */

/* INSERT id=<n> nome='<nome>' */
void processar_insert(BancoDados *bd, const char *req, char *resp)
{
    int  id;
    char nome[NOME_LEN];

    if (sscanf(req, "INSERT id=%d nome='%49[^']'", &id, nome) != 2) {
        snprintf(resp, LOG_LEN, "ERRO: sintaxe INSERT invalida → %s", req);
        return;
    }

    pthread_mutex_lock(&bd->mutex);

    /* verifica duplicata */
    for (int i = 0; i < bd->total; i++) {
        if (bd->tabela[i].ativo && bd->tabela[i].id == id) {
            pthread_mutex_unlock(&bd->mutex);
            snprintf(resp, LOG_LEN, "ERRO: id=%d ja existe.", id);
            return;
        }
    }

    if (bd->total >= MAX_REGISTROS) {
        pthread_mutex_unlock(&bd->mutex);
        snprintf(resp, LOG_LEN, "ERRO: banco cheio (max=%d).", MAX_REGISTROS);
        return;
    }

    bd->tabela[bd->total].id    = id;
    strncpy(bd->tabela[bd->total].nome, nome, NOME_LEN - 1);
    bd->tabela[bd->total].ativo = 1;
    bd->total++;

    pthread_mutex_unlock(&bd->mutex);
    snprintf(resp, LOG_LEN, "OK: INSERT id=%d nome='%s'", id, nome);
}

/* SELECT * | SELECT nome WHERE id=<n> */
void processar_select(BancoDados *bd, const char *req, char *resp)
{
    /* Usa rwlock → múltiplas leituras simultâneas são permitidas */
    pthread_rwlock_rdlock(&bd->rwlock);

    /* SELECT * */
    if (strstr(req, "SELECT *") != NULL) {
        char buf[LOG_LEN] = "OK: SELECT *\n";
        int found = 0;
        for (int i = 0; i < bd->total; i++) {
            if (bd->tabela[i].ativo) {
                char linha[128];
                snprintf(linha, sizeof(linha), "  id=%-4d nome=%s\n",
                         bd->tabela[i].id, bd->tabela[i].nome);
                strncat(buf, linha, LOG_LEN - strlen(buf) - 1);
                found++;
            }
        }
        if (!found) strncat(buf, "  (vazio)\n", LOG_LEN - strlen(buf) - 1);
        strncpy(resp, buf, LOG_LEN - 1);

    } else {
        /* SELECT nome WHERE id=<n> */
        int id;
        if (sscanf(req, "SELECT nome WHERE id=%d", &id) != 1) {
            strncpy(resp, "ERRO: sintaxe SELECT invalida.", LOG_LEN - 1);
            pthread_rwlock_unlock(&bd->rwlock);
            return;
        }
        int found = 0;
        for (int i = 0; i < bd->total; i++) {
            if (bd->tabela[i].ativo && bd->tabela[i].id == id) {
                snprintf(resp, LOG_LEN, "OK: id=%d nome=%s", id, bd->tabela[i].nome);
                found = 1;
                break;
            }
        }
        if (!found)
            snprintf(resp, LOG_LEN, "OK: id=%d nao encontrado.", id);
    }

    pthread_rwlock_unlock(&bd->rwlock);
}

/* DELETE WHERE id=<n> */
void processar_delete(BancoDados *bd, const char *req, char *resp)
{
    int id;
    if (sscanf(req, "DELETE WHERE id=%d", &id) != 1) {
        snprintf(resp, LOG_LEN, "ERRO: sintaxe DELETE invalida → %s", req);
        return;
    }

    pthread_mutex_lock(&bd->mutex);

    for (int i = 0; i < bd->total; i++) {
        if (bd->tabela[i].ativo && bd->tabela[i].id == id) {
            bd->tabela[i].ativo = 0;   /* soft-delete */
            pthread_mutex_unlock(&bd->mutex);
            snprintf(resp, LOG_LEN, "OK: DELETE id=%d", id);
            return;
        }
    }

    pthread_mutex_unlock(&bd->mutex);
    snprintf(resp, LOG_LEN, "ERRO: id=%d nao encontrado.", id);
}

/* UPDATE SET nome='<nome>' WHERE id=<n> */
void processar_update(BancoDados *bd, const char *req, char *resp)
{
    int  id;
    char nome[NOME_LEN];

    if (sscanf(req, "UPDATE SET nome='%49[^']' WHERE id=%d", nome, &id) != 2) {
        snprintf(resp, LOG_LEN, "ERRO: sintaxe UPDATE invalida → %s", req);
        return;
    }

    pthread_mutex_lock(&bd->mutex);

    for (int i = 0; i < bd->total; i++) {
        if (bd->tabela[i].ativo && bd->tabela[i].id == id) {
            strncpy(bd->tabela[i].nome, nome, NOME_LEN - 1);
            pthread_mutex_unlock(&bd->mutex);
            snprintf(resp, LOG_LEN, "OK: UPDATE id=%d nome='%s'", id, nome);
            return;
        }
    }

    pthread_mutex_unlock(&bd->mutex);
    snprintf(resp, LOG_LEN, "ERRO: id=%d nao encontrado.", id);
}

/* Dispatcher: identifica e despacha a operação */
void processar_req(BancoDados *bd, const char *req, char *resp)
{
    if      (strncmp(req, "INSERT", 6) == 0) processar_insert(bd, req, resp);
    else if (strncmp(req, "SELECT", 6) == 0) processar_select(bd, req, resp);
    else if (strncmp(req, "DELETE", 6) == 0) processar_delete(bd, req, resp);
    else if (strncmp(req, "UPDATE", 6) == 0) processar_update(bd, req, resp);
    else snprintf(resp, LOG_LEN, "ERRO: operacao desconhecida → %s", req);
}

/* ══════════════════════════════════════════
   Worker thread
   ══════════════════════════════════════════ */
typedef struct {
    int id_thread;
} WorkerArgs;

static void *worker(void *arg)
{
    WorkerArgs *wa = (WorkerArgs *)arg;
    char req [REQ_LEN];
    char resp[LOG_LEN];
    char log_buf[LOG_LEN + 64];

    snprintf(log_buf, sizeof(log_buf), "Worker #%d iniciado.", wa->id_thread);
    log_msg(log_buf);

    while (1) {
        fila_pop(&fila, req);

        if (req[0] == '\0') {
            /* fila encerrada e vazia */
            snprintf(log_buf, sizeof(log_buf), "Worker #%d encerrando.", wa->id_thread);
            log_msg(log_buf);
            break;
        }

        /* remove newline caso exista */
        req[strcspn(req, "\n")] = '\0';

        snprintf(log_buf, sizeof(log_buf), "Worker #%d processando: %s", wa->id_thread, req);
        log_msg(log_buf);

        processar_req(&banco, req, resp);

        snprintf(log_buf, sizeof(log_buf), "Worker #%d resposta: %s", wa->id_thread, resp);
        log_msg(log_buf);

        /* Escreve resposta no FIFO de saída */
        int fd_resp = open(FIFO_RESP, O_WRONLY | O_NONBLOCK);
        if (fd_resp >= 0) {
            char linha[LOG_LEN + 2];
            snprintf(linha, sizeof(linha), "%s\n", resp);
            write(fd_resp, linha, strlen(linha));
            close(fd_resp);
        }

        /* Exibe também no terminal do servidor */
        printf("[Thread #%d] %s\n  → %s\n", wa->id_thread, req, resp);
        fflush(stdout);
    }

    free(wa);
    return NULL;
}

/* ══════════════════════════════════════════
   Thread leitora do FIFO de requisições
   ══════════════════════════════════════════ */
static void *leitor_fifo(void *arg)
{
    (void)arg;
    log_msg("Thread leitora aguardando requisicoes...");
    printf("[Servidor] Aguardando requisicoes em %s ...\n", FIFO_REQ);
    fflush(stdout);

    while (1) {
        /* Abre bloqueando até ter um escritor */
        int fd = open(FIFO_REQ, O_RDONLY);
        if (fd < 0) {
            perror("open FIFO_REQ");
            sleep(1);
            continue;
        }

        char buf[REQ_LEN];
        ssize_t n;
        while ((n = read(fd, buf, sizeof(buf) - 1)) > 0) {
            buf[n] = '\0';

            /* pode chegar mais de uma requisição por leitura (separadas por \n) */
            char *linha = strtok(buf, "\n");
            while (linha) {
                if (strlen(linha) > 0) {
                    if (strcmp(linha, "SAIR") == 0) {
                        /* Sinaliza encerramento */
                        pthread_mutex_lock(&fila.mutex);
                        fila.encerrar = 1;
                        pthread_cond_broadcast(&fila.nao_vazia);
                        pthread_mutex_unlock(&fila.mutex);
                        close(fd);
                        log_msg("Recebido SAIR. Encerrando servidor.");
                        return NULL;
                    }
                    fila_push(&fila, linha);
                }
                linha = strtok(NULL, "\n");
            }
        }
        close(fd);
    }
    return NULL;
}

/* ══════════════════════════════════════════
   main
   ══════════════════════════════════════════ */
int main(void)
{
    printf("╔════════════════════════════════════════╗\n");
    printf("║  Servidor de Banco de Dados Simulado   ║\n");
    printf("║  Pool: %d threads  │  Fila: %d slots  ║\n", NUM_THREADS, FILA_SIZE);
    printf("╚════════════════════════════════════════╝\n\n");

    /* ── Cria FIFOs ── */
    unlink(FIFO_REQ);
    unlink(FIFO_RESP);
    if (mkfifo(FIFO_REQ,  0666) < 0 && errno != EEXIST) { perror("mkfifo REQ");  return 1; }
    if (mkfifo(FIFO_RESP, 0666) < 0 && errno != EEXIST) { perror("mkfifo RESP"); return 1; }

    printf("[Servidor] FIFOs criados:\n  REQ  → %s\n  RESP → %s\n\n", FIFO_REQ, FIFO_RESP);

    /* ── Inicializa banco e fila ── */
    banco_init(&banco);
    fila_init(&fila);

    /* ── Cria pool de workers ── */
    pthread_t workers[NUM_THREADS];
    for (int i = 0; i < NUM_THREADS; i++) {
        WorkerArgs *wa = malloc(sizeof(WorkerArgs));
        wa->id_thread  = i + 1;
        if (pthread_create(&workers[i], NULL, worker, wa) != 0) {
            perror("pthread_create worker");
            return 1;
        }
    }
    printf("[Servidor] Pool de %d threads criado.\n\n", NUM_THREADS);

    /* ── Thread leitora (IPC) ── */
    pthread_t tid_leitor;
    if (pthread_create(&tid_leitor, NULL, leitor_fifo, NULL) != 0) {
        perror("pthread_create leitor");
        return 1;
    }

    /* ── Aguarda encerramento ── */
    pthread_join(tid_leitor, NULL);

    /* Espera workers terminarem */
    for (int i = 0; i < NUM_THREADS; i++)
        pthread_join(workers[i], NULL);

    /* Cleanup */
    pthread_mutex_destroy(&banco.mutex);
    pthread_rwlock_destroy(&banco.rwlock);
    pthread_mutex_destroy(&fila.mutex);
    pthread_cond_destroy (&fila.nao_vazia);
    pthread_cond_destroy (&fila.nao_cheia);

    unlink(FIFO_REQ);
    unlink(FIFO_RESP);

    printf("\n[Servidor] Encerrado. Log salvo em %s\n", LOG_FILE);
    return 0;
}
