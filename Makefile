CC      = gcc
CFLAGS  = -Wall -Wextra -g -pthread
TARGETS = servidor cliente_teste

all: $(TARGETS)

servidor: servidor.c banco.h
	$(CC) $(CFLAGS) -o servidor servidor.c

cliente_teste: cliente_teste.c banco.h
	$(CC) $(CFLAGS) -o cliente_teste cliente_teste.c

clean:
	rm -f $(TARGETS) banco.log /tmp/bd_requisicoes /tmp/bd_respostas

.PHONY: all clean
