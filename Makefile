CC=gcc
CFLAGS=-Wall -pthread

all: chat_server

chat_server: src/main.c src/client.h
	$(CC) $(CFLAGS) src/main.c -o chat_server

clean:
	rm -f chat_server
