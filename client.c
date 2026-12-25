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

#define BUFFER_SIZE 1024

void error(const char* message) {
  perror(message);
  exit(EXIT_FAILURE);
}

int main(int argc, char* argv[])
{

  // argv[1] IP
  // argv[2] PORT

  if (argc != 3) {
    fprintf(stderr, "main: invalid argument count was passed!\n");
    return EXIT_FAILURE;
  }

  int socket_fd;
  struct sockaddr_in address;
  char buffer[BUFFER_SIZE] = { 0 };
  memset(&address, 0, sizeof(address));
  address.sin_port = htons(atoi(argv[2]));
  address.sin_family = AF_INET;

  if (inet_pton(AF_INET, argv[1], &address.sin_addr) != 1) {
    error("inet_pton: failed to convert IP Address\n");
  }


  if ((socket_fd = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
    error("main: failed to create socket\n");
  }

  if (connect(socket_fd, (const struct sockaddr*)&address, (socklen_t)sizeof(address)) == -1) {
    error("connect: failed to connect to a server!\n");
  }

  printf("Connected successfully!\n");

  while (true) {
    if (fgets(buffer, BUFFER_SIZE, stdin)) {
      if (strcmp(buffer, "/quit\n") == 0) break;

      if (write(socket_fd, buffer, strlen(buffer)) == -1) {
        error("write: failed to write a message\n");
      }
    }
  }
  close(socket_fd);
  return EXIT_SUCCESS;
}
