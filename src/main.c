#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <arpa/inet.h>
#include "client.h"
#include "signal.h"

#define MAX_CLIENTS 100

FILE *log_file = NULL;

client_t *clients[MAX_CLIENTS];
pthread_mutex_t clients_mutex = PTHREAD_MUTEX_INITIALIZER;
int server_fd;

void log_event(const char *msg) {
    if (log_file) {
        fprintf(log_file, "%s", msg);
        fflush(log_file);
    }
}

void broadcast_message(const char *msg, int sender_socket) {
    pthread_mutex_lock(&clients_mutex);
    for (int i = 0; i < MAX_CLIENTS; ++i) {
        if (clients[i] && clients[i]->socket != sender_socket) {
            send(clients[i]->socket, msg, strlen(msg), 0);
        }
    }
    pthread_mutex_unlock(&clients_mutex);
}

void remove_client(int socket) {
    pthread_mutex_lock(&clients_mutex);
    for (int i = 0; i < MAX_CLIENTS; ++i) {
        if (clients[i] && clients[i]->socket == socket) {
            close(clients[i]->socket);
            free(clients[i]);
            clients[i] = NULL;
            break;
        }
    }
    pthread_mutex_unlock(&clients_mutex);
}

void *handle_client(void *arg) {
    client_t *cli = (client_t *)arg;
    char buffer[512];
    int bytes_read;

    // Pętla do skutecznego pobrania nicka
    while (1) {
        char *prompt = "Podaj swój nick (max 31 znaków): ";
        send(cli->socket, prompt, strlen(prompt), 0);

        memset(cli->nick, 0, sizeof(cli->nick));
        bytes_read = recv(cli->socket, cli->nick, sizeof(cli->nick) - 1, 0);

        if (bytes_read <= 0) {
            remove_client(cli->socket);
            pthread_exit(NULL);
        }

        // Usuń znak nowej linii
        cli->nick[strcspn(cli->nick, "\r\n")] = '\0';

        // Sprawdź czy nick nie jest pusty
        if (strlen(cli->nick) == 0) {
            char *err = "Nick nie może być pusty!\n";
            send(cli->socket, err, strlen(err), 0);
            continue;
        }

        // Sprawdź czy nick jest unikalny
        int nick_taken = 0;
        pthread_mutex_lock(&clients_mutex);
        for (int i = 0; i < MAX_CLIENTS; ++i) {
            if (clients[i] && clients[i] != cli && strcmp(clients[i]->nick, cli->nick) == 0) {
                nick_taken = 1;
                break;
            }
        }
        pthread_mutex_unlock(&clients_mutex);

        if (nick_taken) {
            char *err = "Ten nick jest już zajęty!\n";
            send(cli->socket, err, strlen(err), 0);
            continue;
        }

        break;
    }

    snprintf(buffer, sizeof(buffer), "%s dołączył do czatu.\n", cli->nick);
    broadcast_message(buffer, cli->socket);
    log_event(buffer);

    while ((bytes_read = recv(cli->socket, buffer, sizeof(buffer)-1, 0)) > 0) {
        buffer[bytes_read] = '\0';
        buffer[strcspn(buffer, "\r\n")] = '\0';

        // Sprawdź czy wiadomość nie jest pusta
        if (strlen(buffer) == 0) {
            char *err = "Nie możesz wysłać pustej wiadomości!\n";
            send(cli->socket, err, strlen(err), 0);
            continue;
        }

        // Sprawdź czy wiadomość nie przekracza dozwolonego bufora
        if (strlen(buffer) > 400) {
            char *err = "Wiadomość jest za długa (max 400 znaków)!\n";
            send(cli->socket, err, strlen(err), 0);
            continue;
        }

        char msg[600];
        snprintf(msg, sizeof(msg), "%s: %s\n", cli->nick, buffer);
        broadcast_message(msg, cli->socket);
        log_event(msg);
    }

    snprintf(buffer, sizeof(buffer), "%s opuścił czat.\n", cli->nick);
    broadcast_message(buffer, cli->socket);
    log_event(buffer);
    remove_client(cli->socket);
    pthread_exit(NULL);
}

void cleanup(int signo) {
    printf("\nZamykanie serwera...\n");
    if (log_file) fclose(log_file);
    if (server_fd > 0) close(server_fd);

    pthread_mutex_lock(&clients_mutex);
    for (int i = 0; i < MAX_CLIENTS; ++i) {
        if (clients[i]) {
            close(clients[i]->socket);
            free(clients[i]);
            clients[i] = NULL;
        }
    }
    pthread_mutex_unlock(&clients_mutex);

    exit(0);
}

int main(int argc, char *argv[]) {
    if (argc != 2) {
        printf("Użycie: %s [port]\n", argv[0]);
        return 1;
    }

    log_file = fopen("log.txt", "w");
    if (!log_file) {
        perror("Nie mozna otworzyc pliku log.txt");
        return 1;
    }
    
    signal(SIGINT, cleanup);
    
    int port = atoi(argv[1]);
    int server_fd, new_socket;
    struct sockaddr_in server_addr, client_addr;
    socklen_t addr_len = sizeof(client_addr);

    server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        perror("socket");
        return 1;
    }

    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(port);

    if (bind(server_fd, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        perror("bind");
        return 1;
    }

    if (listen(server_fd, 10) < 0) {
        perror("listen");
        return 1;
    }

    printf("Serwer czatu działa na porcie %d\n", port);

    while (1) {
        new_socket = accept(server_fd, (struct sockaddr*)&client_addr, &addr_len);
        if (new_socket < 0) {
            perror("accept");
            continue;
        }

        client_t *cli = (client_t *)malloc(sizeof(client_t));
        cli->socket = new_socket;
        cli->address = client_addr;

        pthread_mutex_lock(&clients_mutex);
        int added = 0;
        for (int i = 0; i < MAX_CLIENTS; ++i) {
            if (!clients[i]) {
                clients[i] = cli;
                added = 1;
                break;
            }
        }
        pthread_mutex_unlock(&clients_mutex);

        if (!added) {
            char *msg = "Serwer pełny!\n";
            send(new_socket, msg, strlen(msg), 0);
            close(new_socket);
            free(cli);
            continue;
        }

        pthread_t tid;
        pthread_create(&tid, NULL, handle_client, (void*)cli);
        pthread_detach(tid);
    }
    if (log_file) fclose(log_file);
    return 0;
}
