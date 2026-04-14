#ifndef BANCO_H
#define BANCO_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <errno.h>
#include <time.h>

/* ──────────────────────────────────────────
   Configurações gerais
   ────────────────────────────────────────── */
#define MAX_REGISTROS   100
#define NOME_LEN        50
#define REQ_LEN         256
#define LOG_LEN         512
#define NUM_THREADS     4          /* tamanho do pool de threads         */
#define FIFO_REQ        "/tmp/bd_requisicoes"   /* pipe: cliente → server */
#define FIFO_RESP       "/tmp/bd_respostas"     /* pipe: server → cliente */
#define LOG_FILE        "banco.log"

/* ──────────────────────────────────────────
   Estrutura de um registro (tupla)
   ────────────────────────────────────────── */
typedef struct {
    int  id;
    char nome[NOME_LEN];
    int  ativo;          /* 0 = deletado (soft-delete) */
} Registro;

/* ──────────────────────────────────────────
   Banco de dados em memória
   ────────────────────────────────────────── */
typedef struct {
    Registro     tabela[MAX_REGISTROS];
    int          total;          /* quantidade de slots usados */
    pthread_mutex_t mutex;       /* exclusão mútua na tabela   */
    pthread_rwlock_t rwlock;     /* rwlock para SELECT paralelo */
} BancoDados;

/* ──────────────────────────────────────────
   Fila de requisições (produtor/consumidor)
   ────────────────────────────────────────── */
#define FILA_SIZE 64

typedef struct {
    char       itens[FILA_SIZE][REQ_LEN];
    int        cabeca;
    int        cauda;
    int        count;
    pthread_mutex_t mutex;
    pthread_cond_t  nao_vazia;
    pthread_cond_t  nao_cheia;
    int        encerrar;   /* sinaliza threads para sair */
} FilaRequisicoes;

/* ──────────────────────────────────────────
   Protótipos
   ────────────────────────────────────────── */
void banco_init(BancoDados *bd);
void fila_init(FilaRequisicoes *fila);
void fila_push(FilaRequisicoes *fila, const char *req);
void fila_pop (FilaRequisicoes *fila, char *req);

void processar_insert (BancoDados *bd, const char *req, char *resp);
void processar_select (BancoDados *bd, const char *req, char *resp);
void processar_delete (BancoDados *bd, const char *req, char *resp);
void processar_update (BancoDados *bd, const char *req, char *resp);
void processar_req    (BancoDados *bd, const char *req, char *resp);

void log_msg(const char *msg);

#endif /* BANCO_H */
