#include <errno.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <stdlib.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <stdbool.h>
#include <pthread.h>
#include <poll.h>
#include <signal.h>
#include <sys/time.h>

#define MAX_MESSAGE_SIZE 1024

void error(const char* message) {
  perror(message);
  exit(EXIT_FAILURE);
}

typedef struct {
  int fd;
  struct sockaddr_in address;
  char buffer[MAX_MESSAGE_SIZE];
  pthread_t reading_thread;
  bool running;
  pthread_mutex_t mutex;
} client_t;

bool client_is_running(client_t* client) {
  bool b;
  pthread_mutex_lock(&client->mutex);
  b = client->running;
  pthread_mutex_unlock(&client->mutex);
  return b;
}

void client_shutdown(client_t* client) {
  pthread_mutex_lock(&client->mutex);
  client->running = false;
  pthread_mutex_unlock(&client->mutex);
}

void* reading_thread(void* args) {
  client_t* client = (client_t*)args;
  int len;
  while (client_is_running(client)) {
    len = read(client->fd, client->buffer, MAX_MESSAGE_SIZE - 1);
    if (len > 0) {
      client->buffer[len] = '\0';
      printf("%s", client->buffer);
    }
    else {
      if (len == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        continue;
      }
      break;
    }
  }
  client_shutdown(client);
  return NULL;
}

void set_client_timeout(client_t* self, struct timeval tv) {
  if (setsockopt(self->fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) == -1) {
    error("setsockopt: failed to set socket timeout!\n");
  }
}

void init_client(client_t* self, char* address, char* port) {

  memset(&self->buffer, 0, MAX_MESSAGE_SIZE);
  memset(&self->address, 0, sizeof(self->address));
  self->address.sin_port = htons(atoi(port));
  self->address.sin_family = AF_INET;

  if (inet_pton(AF_INET, address, &self->address.sin_addr) != 1) {
    error("inet_pton: failed to convert IP Address\n");
  }

  if ((self->fd = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
    error("main: failed to create socket\n");
  }
  struct timeval tv = { .tv_sec = 1, .tv_usec = 0 };
  set_client_timeout(self, tv);

  pthread_mutex_init(&self->mutex, NULL);
}

void connect_client(client_t* self) {
  if (connect(self->fd, (const struct sockaddr*)&self->address, (socklen_t)sizeof(self->address)) == -1) {
    error("connect: failed to connect to a server!\n");
  }
  else { printf("Connected successfully!\n"); }
  self->running = true;
  if (pthread_create(&self->reading_thread, NULL, &reading_thread, self) != 0) {
    error("pthread_create: failed to create a reading thread!\n");
  }
}

void client_destroy(client_t* self) {
  client_shutdown(self);
  pthread_join(self->reading_thread, NULL);
  close(self->fd);
  pthread_mutex_destroy(&self->mutex);
}





int main(int argc, char* argv[])
{

  // argv[1] IP
  // argv[2] PORT

  if (argc != 3) {
    fprintf(stderr, "main: invalid argument count was passed!\n");
    return EXIT_FAILURE;
  }
  signal(SIGPIPE, SIG_IGN);
  client_t client;
  init_client(&client, argv[1], argv[2]);

  connect_client(&client);

  char buffer[MAX_MESSAGE_SIZE];
  // keyboard fd = STDIN_FILENO
  struct pollfd pfd = { .fd = STDIN_FILENO, .events = POLLIN, .revents = 0 };
  while (client_is_running(&client)) {
    int p = poll(&pfd, 1, 500);
    if (p == -1) {
      perror("poll: there was an error\n");
      break;
    }
    else if (p == 0) continue;
    if (fgets(buffer, MAX_MESSAGE_SIZE, stdin)) {
      if (strcmp(buffer, "/quit\n") == 0) {
        break;
      }

      if (write(client.fd, buffer, strlen(buffer)) == -1) {
        perror("write: failed to write a message\n");
        break;
      }
    }
    else {
      break;
    }
  }
  client_destroy(&client);
  return EXIT_SUCCESS;
}
