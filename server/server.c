#include <errno.h>
#include <signal.h>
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
#define MAX_MESSAGE_SIZE 1024
#define BUFFER_SIZE 10
#define CLIENTS 2
#define CAP_FULL_MESSAGE "Sorry capacity is full! Try again later...\n"
#define UNKNOWN_MESSAGE "Sorry unknown command!\n"
#define OK_MESSAGE "Ok\n"
#define TOO_LONG_MESSAGE "Error: message is too long!\n"
#define MSG "MSG"
#define QUIT "QUIT"
#define MSG "MSG"

void error(const char* message) {
  perror(message);
  exit(EXIT_FAILURE);
}

typedef struct {
  char* text;
  size_t size;
} string_t;

void string_init(string_t* self, const char* text) {
  self->size = strlen(text);
  self->text = malloc(self->size + 1);
  if (self->text == NULL) {
    error("string_init\n");
  }
  memcpy(self->text, text, self->size + 1);
}

void string_destroy(string_t* self) {
  self->size = 0;
  free(self->text);
  self->text = NULL;
}

int string_append(string_t* self, const char* text) {
  size_t text_size = strlen(text);
  char* temp = realloc(self->text, self->size + text_size + 1);
  if (temp == NULL) {
    return -1;
  }
  memcpy(temp + self->size, text, text_size + 1);
  self->text = temp;
  self->size += text_size;
  return 0;
}

typedef enum state {
  IDLE = 0,
  RUNNING = 1,
  ENDED = 2
} state;

typedef struct server server_t;

typedef struct {
  int id;
  int socket_fd;
  state state;
  pthread_t thread;
  server_t* server;
  char buffer[MAX_MESSAGE_SIZE];
} client_t;

struct server {
  bool running;
  pthread_mutex_t mutex;
  sem_t sem;
  int passive_socket;
  socklen_t address_len;
  struct sockaddr_in address;
  pthread_t keyboard_thread;
  client_t clients[CLIENTS];
  pthread_mutex_t clients_mutex[CLIENTS];
};

typedef struct {
  int client_id;
  string_t text;
} message_t;

typedef struct {
  message_t buffer[BUFFER_SIZE];
  size_t head;
  size_t tail;
  size_t count;
  pthread_mutex_t mutex;
  pthread_cond_t not_empty;
  pthread_cond_t not_full;
} buffer_t;

void init_buffer(buffer_t* self) {
  self->head = self->tail = self->count = 0;
  pthread_mutex_init(&self->mutex, NULL);
  pthread_cond_init(&self->not_empty, NULL);
  pthread_cond_init(&self->not_full, NULL);
}

void destroy_buffer(buffer_t* self) {
  pthread_mutex_lock(&self->mutex);
  for (int i = 0; i < self->count; i++) {
    string_destroy(&self->buffer[self->tail].text);
    self->tail = (self->tail + 1) % BUFFER_SIZE;
  }

  pthread_mutex_unlock(&self->mutex);
  pthread_mutex_destroy(&self->mutex);
  pthread_cond_destroy(&self->not_empty);
  pthread_cond_destroy(&self->not_full);
}

void push_message(buffer_t* self, message_t message) {
  pthread_mutex_lock(&self->mutex);
  while (self->count == BUFFER_SIZE) {
    pthread_cond_wait(&self->not_full, &self->mutex);
  }

  self->buffer[self->head] = message;
  self->count++;
  self->head = (self->head + 1) % BUFFER_SIZE;

  pthread_mutex_unlock(&self->mutex);
  pthread_cond_broadcast(&self->not_empty);
}

int pop_message(buffer_t* self, message_t* out) {
  pthread_mutex_lock(&self->mutex);
  while (self->count == 0) {
    pthread_cond_wait(&self->not_empty, &self->mutex);
  }

  *out = self->buffer[self->tail];
  self->count--;
  self->tail = (self->tail + 1) % BUFFER_SIZE;

  pthread_mutex_unlock(&self->mutex);
  pthread_cond_broadcast(&self->not_full);
}

state get_state_client(server_t* server, int id) {
  state s;
  pthread_mutex_lock(&server->clients_mutex[id]);
  s = server->clients[id].state;
  pthread_mutex_unlock(&server->clients_mutex[id]);
  return s;
}

int get_client_index(server_t* self) {
  for (int i = 0; i < CLIENTS; i++) {
    enum state s = get_state_client(self, i);
    if (s == ENDED || s == IDLE) {
      if (s == ENDED)
        pthread_join(self->clients[i].thread, NULL);
      return i;
    }
  }
  return -1;
}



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
  for (int i = 0; i < CLIENTS; i++) {
    pthread_mutex_init(&self->clients_mutex[i], NULL);
    self->clients[i].state = IDLE;
    self->clients[i].server = self;
  }
  pthread_mutex_init(&self->mutex, NULL);
  self->address_len = sizeof(self->address);
  memset(&self->address, 0, self->address_len);
  if (inet_pton(AF_INET, ADDRESS, &self->address.sin_addr) != 1) {
    error("init_server: failed to convert ipv4 address into binary form\n");
  }
  self->address.sin_family = AF_INET;
  self->address.sin_port = htons(PORT);
  sem_init(&self->sem, 0, CLIENTS);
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

void stop_server(server_t* self) {
  pthread_mutex_lock(&self->mutex);
  self->running = false;
  pthread_mutex_unlock(&self->mutex);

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

void start_server(server_t* self) {
  pthread_mutex_lock(&self->mutex);
  self->running = true;
  pthread_mutex_unlock(&self->mutex);
  pthread_create(&self->keyboard_thread, NULL, &keyboard_thread, self);
}


void destroy_server(server_t* self) {
  for (int i = 0; i < CLIENTS; i++) {
    if (get_state_client(self, i) != IDLE) {
      pthread_join(self->clients[i].thread, NULL);
    }
    pthread_mutex_destroy(&self->clients_mutex[i]);
  }

  pthread_mutex_destroy(&self->mutex);
  sem_destroy(&self->sem);
  close(self->passive_socket);
}



void change_state_client(client_t* client, enum state state) {
  pthread_mutex_lock(&client->server->clients_mutex[client->id]);
  client->state = state;
  pthread_mutex_unlock(&client->server->clients_mutex[client->id]);;
}



void init_client(client_t* self, int id, int fd) {
  self->id = id;
  self->socket_fd = fd;
  change_state_client(self, RUNNING);
}

/**
 * When success returns non-negative number, otherwise -1.
 * QUIT - command returns 1,
 * MSG - command returns 0;
 */
int execute_command(char* line, client_t* client) {
  int size = strlen(line);
  char temp[size + 1];
  char* command_end;
  if ((command_end = strchr(line, ' ')) == NULL) {
    // UNKNOWN COMMAND OR QUIT
    if (strcmp(line, QUIT) == 0) {
      // quit
      return 1;
    }
    else {
      // unknown
      return -1;
    }
  }
  int command_size = command_end - line;
  memmove(temp, line, command_size);
  temp[command_size] = '\0';
  if (strcmp(temp, MSG) != 0) {
    // UNKNOWN COMMAND
    return -1;
  }
  else {
    // MSG COMMAND
    if (size - command_size - 1 <= 0) return -1; // not a complete MSG command
    memmove(temp, command_end + 1, size - command_size); // text after command
    // send MSG
    printf("Client %d: %s\n", client->id, temp);
    return 0;
  }
}

void* client_thread(void* args) {
  client_t* client = (client_t*)args;
  printf("New client has connected!\n");

  int len;
  int offset = 0;
  bool interrupt = false;
  while (server_is_running(client->server)) {
    if (interrupt) break;
    len = read(client->socket_fd, client->buffer + offset, MAX_MESSAGE_SIZE - offset - 1);
    if (len == -1) {
      if (errno == EAGAIN || errno == EWOULDBLOCK) continue;
      break;
    }
    else if (len == 0) {
      break;
    }

    char* c;
    offset += len;
    client->buffer[offset] = '\0';
    while ((c = strchr(client->buffer, '\n')) != NULL) {
      int size = c - client->buffer;
      char temp[++size];
      offset -= size;
      memcpy(temp, client->buffer, size);
      memmove(client->buffer, (client->buffer + size), offset);
      temp[size - 1] = '\0';
      client->buffer[offset] = '\0';
      int response = execute_command(temp, client);
      if (response == 1) {
        interrupt = true;
        write(client->socket_fd, OK_MESSAGE, strlen(OK_MESSAGE));
        break;
      }
      else {
        if (response == -1) {
          write(client->socket_fd, UNKNOWN_MESSAGE, strlen(UNKNOWN_MESSAGE));
        }
        else {
          // message was sent!
          write(client->socket_fd, OK_MESSAGE, strlen(OK_MESSAGE));
        }
      }
    }
    if (offset == MAX_MESSAGE_SIZE - 1) {
      printf(TOO_LONG_MESSAGE);
      write(client->socket_fd, TOO_LONG_MESSAGE, strlen(TOO_LONG_MESSAGE));
      break;
    }
  }


  printf("Closing client!\n");
  close(client->socket_fd);
  change_state_client(client, ENDED);
  sem_post(&client->server->sem);
  return NULL;
}



void server_run(server_t* self) {
  while (server_is_running(self)) {
    int client_socket = server_accept(self);
    int sem_val;
    sem_getvalue(&self->sem, &sem_val);
    if (sem_val > 0) printf("Waiting for client to connect... \n");
    if (client_socket < 0) {
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        // Timeout passed and no client has connected!
        continue;
      }
      error("accept: there was an error when accept()\n");
    }
    else {
      if (sem_trywait(&self->sem) == 0) {
        int id = get_client_index(self);
        init_client(&self->clients[id], id, client_socket);
        if (pthread_create(&self->clients[id].thread, NULL, &client_thread, &self->clients[id]) != 0) {
          close(client_socket);
          change_state_client(&self->clients[id], IDLE);
          sem_post(&self->sem);
        }
      }
      else {
        if (write(client_socket, CAP_FULL_MESSAGE, strlen(CAP_FULL_MESSAGE)) == -1) {
          perror("write\n");
        }
        close(client_socket);
      }
    }

  }

  pthread_join(self->keyboard_thread, NULL);
}



int main() {
  signal(SIGPIPE, SIG_IGN);
  printf("App has started!\n");
  server_t server;
  init_server(&server);

  start_server(&server);

  server_run(&server);
  printf("Destroying server\n");
  destroy_server(&server);
  return 0;
}
