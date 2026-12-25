#include <errno.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <errno.h>
#include <sys/time.h>
#include <arpa/inet.h>
#include <stdbool.h>
#include <pthread.h>
#include <semaphore.h>

#define ADDRESS "127.0.0.1"
#define PORT 20193
#define BUFFER_SIZE 1024
#define CLIENTS 1
#define CAP_FULL_MESSAGE "Sorry capacity is full! Try again later...\n"

void error(const char* message) {
  perror(message);
  exit(EXIT_FAILURE);
}

enum state {
  IDLE = 0,
  RUNNING = 1,
  ENDED = 2
};

typedef struct {
  bool running;
  pthread_mutex_t mutex;
  int passive_socket;
  socklen_t address_len;
  struct sockaddr_in address;
} server_t;

void bind_server(server_t* self) {
  if (bind(self->passive_socket, (struct sockaddr*)&self->address, sizeof(self->address)) == -1) {
    error("bind: failed to bind socket and address\n");
  }
}

void set_socket_timeout(const int* passive_socket, struct timeval* tv) {
  if (setsockopt(*passive_socket, SOL_SOCKET, SO_RCVTIMEO, tv, sizeof(*tv)) == -1) {
    error("setsockopt: failed to set SO_RCVTIMEO for server socket\n");
  }
}

void set_socket_options(const int* passive_socket, int* option) {
  if (setsockopt(*passive_socket, SOL_SOCKET, SO_REUSEADDR, option, sizeof(*option)) == -1) {
    error("setsockopt: failed to set SO_REUSEADDR for server socket\n");
  }
}

void init_server_socket(server_t* self) {
  if ((self->passive_socket = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
    error("socket: failed to initialize a socket!\n");
  }

  int yes = 1;
  struct timeval tv = { .tv_sec = 1, .tv_usec = 0 };

  set_socket_options(&self->passive_socket, &yes);
  set_socket_timeout(&self->passive_socket, &tv);
}

void init_server(server_t* self) {
  self->running = false;
  pthread_mutex_init(&self->mutex, NULL);
  self->address_len = sizeof(self->address);
  memset(&self->address, 0, self->address_len);
  if (inet_pton(AF_INET, ADDRESS, &self->address.sin_addr) != 1) {
    error("init_server: failed to convert ipv4 address into binary form\n");
  }
  self->address.sin_family = AF_INET;
  self->address.sin_port = htons(PORT);

  init_server_socket(self);
  bind_server(self);
  if (listen(self->passive_socket, 1) == -1) {
    error("listen: failed to start listening\n");
  }
}

int server_accept(server_t* self) {
  return accept(self->passive_socket, NULL, NULL);
}

bool server_is_running(server_t* self) {
  bool running;
  pthread_mutex_lock(&self->mutex);
  running = self->running;
  pthread_mutex_unlock(&self->mutex);
  return running;
}

void start_server(server_t* self) {
  pthread_mutex_lock(&self->mutex);
  self->running = true;
  pthread_mutex_unlock(&self->mutex);
}

void stop_server(server_t* self) {
  pthread_mutex_lock(&self->mutex);
  self->running = false;
  pthread_mutex_unlock(&self->mutex);

}

void destroy_server(server_t* self) {
  pthread_mutex_destroy(&self->mutex);
  close(self->passive_socket);
}

void* keyboard_thread(void* args) {
  server_t* server = (server_t*)args;
  while (true) {
    int c = getchar();
    if (c == 'q' || c == EOF)
      break;
  }

  stop_server(server);
  return NULL;
}

void server_run(server_t* self) {
  while (server_is_running(self)) {
    int client_socket = server_accept(self);
    printf("Waiting for client to connect... \n");
    if (client_socket < 0) {
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        // Timeout passed and no client has connected!
        continue;
      }
      error("accept: there was an error when accept()\n");
    }
    else {
      printf("New client has connected!\n");
    }
    close(client_socket);
  }
}

int main() {
  printf("App has started!\n");

  server_t server;
  init_server(&server);

  pthread_t keyboard_th;
  start_server(&server);
  pthread_create(&keyboard_th, NULL, &keyboard_thread, &server);

  server_run(&server);

  pthread_join(keyboard_th, NULL);
  destroy_server(&server);
  return 0;
}
