#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/stat.h>
#include <sys/socket.h>
#include <unistd.h>

#include "common.h"
#include "format.h"
#include "includes/dictionary.h"

typedef struct {
    enum {
        WAITING_FOR_VERB,
        WAITING_FOR_HEADER,
        PROCESSING_REQUEST,
        FINISHED,
        INVALID_REQUEST_FORMAT,
        FILE_NOT_PRESENT,
        DATA_SIZE_MISMATCH
    } connection_state;

    int socket_fd;
    int file_fd;
    verb request_type;
    ssize_t file_offset;
    ssize_t buffer_offset;
    char buffer[1024];
    size_t expected_file_size;
    bool file_size_received;
} client_info;

#define MAX_EPOLL_EVENTS 1000
static bool server_running = true;
static vector* available_files;

static void signal_handler(int sig_num) {
    (void)sig_num;
    server_running = false;
}

void set_nonblocking(int fd);
ssize_t read_client(client_info* client, void* buffer, ssize_t bytes_to_read);
ssize_t write_client(const client_info* client, const void* buffer, ssize_t bytes_to_write);
verb process_request(client_info* client);
void get_filename(client_info* client);
void get_request(client_info* client);
void put_request(client_info* client);
void delete_request(client_info* client);
void list_request(client_info* client);
void terminate_connection(const client_info* client);
void send_invalid_request_message(const client_info* client);
void send_file_not_found_message(const client_info* client);
void send_data_mismatch_message(const client_info* client);
void send_error_message_to_client(const client_info* client);
void send_success_message_to_client(const client_info* client);
void* copy_client_info(void* data);

int main(int argc, char** argv) {
    if (argc < 2) {
        print_server_usage();
        exit(1);
    }

    struct sigaction sa;
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART;
    if (sigaction(SIGINT, &sa, NULL) == -1) {
        perror("sigaction() failed");
        exit(1);
    }

    struct addrinfo hints = {0}, *res;
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;

    const int status = getaddrinfo(NULL, argv[1], &hints, &res);
    if (status != 0) {
        fprintf(stderr, "getaddrinfo: %s\n", gai_strerror(status));
        exit(1);
    }

    const int server_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (server_socket == -1) {
        perror("socket() failed");
        freeaddrinfo(res);
        exit(1);
    }

    int opt = 1;
    if (setsockopt(server_socket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) == -1 ||
        setsockopt(server_socket, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt)) == -1) {
        perror("setsockopt() failed");
        exit(1);
    }

    if (bind(server_socket, res->ai_addr, res->ai_addrlen) != 0) {
        perror("bind() failed");
        freeaddrinfo(res);
        exit(1);
    }

    freeaddrinfo(res);

    if (listen(server_socket, 10) != 0) {
        perror("listen() failed");
        exit(1);
    }

    const int epoll_fd = epoll_create1(0);
    if (epoll_fd == -1) {
        perror("epoll_create1() failed");
        exit(1);
    }

    struct epoll_event ev, events[MAX_EPOLL_EVENTS];
    ev.events = EPOLLIN;
    ev.data.fd = server_socket;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, server_socket, &ev) == -1) {
        perror("epoll_ctl() failed: server socket");
        exit(1);
    }

    dictionary* client_connections = dictionary_create(int_hash_function, int_compare, int_copy_constructor,
                                                      int_destructor, copy_client_info, free);

    available_files = string_vector_create();
    char* initial_dir = get_current_dir_name();
    char temp_dir[7] = "XXXXXX";
    if (mkdtemp(temp_dir) == NULL) {
        perror("mkdtemp() failed");
        exit(1);
    }
    print_temp_directory(temp_dir);
    chdir(temp_dir);

    while (server_running) {
        const int num_events = epoll_wait(epoll_fd, events, MAX_EPOLL_EVENTS, -1);
        if (num_events == -1) {
            perror("epoll_wait() failed");
            continue;
        }

        for (int i = 0; i < num_events; ++i) {
            if (events[i].data.fd == server_socket) {
                struct sockaddr_in addr = {0};
                socklen_t addrlen = sizeof(addr);
                int client_socket = accept(server_socket, (struct sockaddr*)&addr, &addrlen);
                if (client_socket == -1) {
                    perror("accept() failed");
                    continue;
                }
                set_nonblocking(client_socket);
                ev.events = EPOLLIN;
                ev.data.fd = client_socket;
                if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client_socket, &ev) == -1) {
                    perror("epoll_ctl() failed: client socket");
                    exit(1);
                }

                client_info new_client = {WAITING_FOR_VERB, client_socket, 0, V_UNKNOWN, 0, 0, {0}, 0, false};
                dictionary_set(client_connections, &client_socket, &new_client);
            } else {
                int client_socket = events[i].data.fd;
                client_info* client = dictionary_get(client_connections, &client_socket);

                switch (client->connection_state) {
                    case WAITING_FOR_VERB:
                        client->request_type = process_request(client);
                        break;
                    case WAITING_FOR_HEADER:
                        get_filename(client);
                        break;
                    case PROCESSING_REQUEST:
                        switch (client->request_type) {
                            case GET:
                                get_request(client);
                                break;
                            case PUT:
                                put_request(client);
                                break;
                            case DELETE:
                                delete_request(client);
                                break;
                            case LIST:
                                list_request(client);
                                break;
                            case V_UNKNOWN:
                                break;
                        }
                        break;
                    default:
                        break;
                }

                if (client->connection_state == FINISHED) {
                    terminate_connection(client);
                    dictionary_remove(client_connections, &client_socket);
                    if (epoll_ctl(epoll_fd, EPOLL_CTL_DEL, client_socket, NULL) == -1) {
                        perror("epoll_ctl() failed: removing client socket");
                        exit(1);
                    }
                } else if (client->connection_state == INVALID_REQUEST_FORMAT) {
                    send_error_message_to_client(client);
                    send_invalid_request_message(client);
                    terminate_connection(client);
                    dictionary_remove(client_connections, &client_socket);
                    if (epoll_ctl(epoll_fd, EPOLL_CTL_DEL, client_socket, NULL) == -1) {
                        perror("epoll_ctl() failed: removing client socket");
                        exit(1);
                    }
                } else if (client->connection_state == FILE_NOT_PRESENT) {
                    send_error_message_to_client(client);
                    send_file_not_found_message(client);
                    terminate_connection(client);
                    dictionary_remove(client_connections, &client_socket);
                    if (epoll_ctl(epoll_fd, EPOLL_CTL_DEL, client_socket, NULL) == -1) {
                        perror("epoll_ctl() failed: removing client socket");
                        exit(1);
                    }
                } else if (client->connection_state == DATA_SIZE_MISMATCH) {
                    send_error_message_to_client(client);
                    send_data_mismatch_message(client);
                    terminate_connection(client);
                    dictionary_remove(client_connections, &client_socket);
                    if (epoll_ctl(epoll_fd, EPOLL_CTL_DEL, client_socket, NULL) == -1) {
                        perror("epoll_ctl() failed: removing client socket");
                        exit(1);
                    }
                }
            }
        }
    }

    dictionary_destroy(client_connections);
    VECTOR_FOR_EACH(available_files, file, unlink(file););
    vector_destroy(available_files);
    chdir(initial_dir);
    free(initial_dir);
    rmdir(temp_dir);
}

void set_nonblocking(const int fd) {
    const int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) {
        perror("fcntl(F_GETFL) failed");
        exit(1);
    }
    if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) == -1) {
        perror("fcntl(F_SETFL) failed");
        exit(1);
    }
}

ssize_t read_client(client_info* client, void* buf, ssize_t n) {
    ssize_t total_read = 0;
    do {
        const ssize_t res = read(client->socket_fd, buf + client->buffer_offset + total_read, n - total_read);
        if (res == -1) {
            client->buffer_offset += total_read;
            if (errno == EAGAIN || errno == EWOULDBLOCK || total_read != 0) {
                return total_read;
            }
            return -2; 
        }
        total_read += res;
        if (res == 0 && total_read < n) {
            client->buffer_offset += total_read;
            return -1; 
        }
    } while (total_read != n);
    client->buffer_offset += total_read;
    return total_read;
}

ssize_t write_client(const client_info* client, const void* buf, ssize_t n) {
    ssize_t total_written = 0;
    while (total_written != n) {
        const ssize_t res = write(client->socket_fd, buf, n);
        if (res == -1 || res == 0) {
            break;
        }
        total_written += res;
    }
    return total_written;
}

verb process_request(client_info* client) {
    ssize_t pos = client->buffer_offset;
    if (pos < 4) {
        ssize_t res = read_client(client, client->buffer, 4 - pos);
        if (res == -1 || res == -2) {
            client->connection_state = INVALID_REQUEST_FORMAT;
            return V_UNKNOWN;
        }
    } else if (pos < 5) {
        ssize_t res = read_client(client, client->buffer, 5 - pos);
        if (res == -1 || res == -2) {
            client->connection_state = INVALID_REQUEST_FORMAT;
            return V_UNKNOWN;
        }
    } else if (pos < 7) {
        ssize_t res = read_client(client, client->buffer, 7 - pos);
        if (res == -1 || res == -2) {
            client->connection_state = INVALID_REQUEST_FORMAT;
            return V_UNKNOWN;
        }
    } else {
        client->connection_state = INVALID_REQUEST_FORMAT;
        return V_UNKNOWN;
    }

    pos = client->buffer_offset;
    if (pos == 4 && strncmp(client->buffer, "GET ", 4) == 0) {
        memset(client->buffer, 0, client->buffer_offset);
        client->buffer_offset = 0;
        client->connection_state = WAITING_FOR_HEADER;
        return GET;
    }
    if (pos == 4 && strncmp(client->buffer, "PUT ", 4) == 0) {
        memset(client->buffer, 0, client->buffer_offset);
        client->buffer_offset = 0;
        client->connection_state = WAITING_FOR_HEADER;
        return PUT;
    }
    if (pos == 5 && strncmp(client->buffer, "LIST\n", 5) == 0) {
        client->connection_state = PROCESSING_REQUEST;
        return LIST;
    }
    if (pos == 7 && strncmp(client->buffer, "DELETE ", 7) == 0) {
        memset(client->buffer, 0, client->buffer_offset);
        client->buffer_offset = 0;
        client->connection_state = WAITING_FOR_HEADER;
        return DELETE;
    }

    return V_UNKNOWN;
}

void get_filename(client_info* client) {
    ssize_t res;
    do {
        res = read(client->socket_fd, client->buffer + client->buffer_offset, 1);
        if (res == -1) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return;
            }
            break;
        }
        client->buffer_offset += res;
    } while (client->buffer[client->buffer_offset - 1] != '\n' && res != 0 && client->buffer_offset != 1024);
    if (client->buffer[client->buffer_offset - 1] == '\n') {
        client->buffer[--client->buffer_offset] = '\0';
        client->connection_state = PROCESSING_REQUEST;
        return;
    }
    if (res == -1 || client->buffer_offset == 1024 || res == 0) {
        client->connection_state = DATA_SIZE_MISMATCH;
    }
}

void get_request(client_info* client) {
    bool file_found = false;
    VECTOR_FOR_EACH(available_files, f, if (strcmp(f, client->buffer) == 0) { file_found = true; break; });
    if (!file_found) {
        client->connection_state = FILE_NOT_PRESENT;
        return;
    }
    send_success_message_to_client(client);

    client->file_fd = open(client->buffer, O_RDONLY);
    struct stat file_stat;
    fstat(client->file_fd, &file_stat);
    size_t file_size = file_stat.st_size;
    if (write_client(client, &file_size, sizeof(file_size)) != sizeof(file_size)) {
        client->connection_state = DATA_SIZE_MISMATCH;
        return;
    }

    char buffer[1024];
    ssize_t bytes_read = 0;
    do {
        bytes_read = read(client->file_fd, buffer, sizeof(buffer));
        if (bytes_read != 0 && bytes_read != -1) {
            write_client(client, buffer, bytes_read);
        }
    } while (bytes_read != 0 && bytes_read != -1);

    client->connection_state = FINISHED;
}

void put_request(client_info* client) {
    if (client->file_fd == 0) {
        bool file_exists = false;
        VECTOR_FOR_EACH(available_files, f, if (strcmp(f, client->buffer) == 0) { file_exists = true; break; });
        if (!file_exists) {
            vector_push_back(available_files, client->buffer);
        }
        client->file_fd = open(client->buffer, O_WRONLY | O_CREAT | O_TRUNC, S_IRWXU);
        memset(client->buffer, 0, client->buffer_offset);
        client->buffer_offset = 0;
    }

    if (!client->file_size_received) {
        read_client(client, &client->expected_file_size, sizeof(client->expected_file_size));
        if ((size_t)client->buffer_offset < sizeof(client->expected_file_size)) {
            return;
        } else {
            client->file_size_received = true;
            client->buffer_offset = 0;
        }
    }

    do {
        ssize_t read_result = read(client->socket_fd, client->buffer, 1024);
        if (read_result == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            return;
        }
        if (read_result == 0 && client->file_offset < (ssize_t)client->expected_file_size) {
            client->connection_state = DATA_SIZE_MISMATCH;
            return;
        }
        write(client->file_fd, client->buffer, read_result);
        client->file_offset += read_result;
    } while (client->file_offset < (ssize_t)client->expected_file_size);

    client->connection_state = FINISHED;
}

void delete_request(client_info* client) {
    bool file_found = false;
    size_t pos = 0;
    VECTOR_FOR_EACH(available_files, f, if (strcmp(f, client->buffer) == 0) { file_found = true; break; });
    if (!file_found) {
        client->connection_state = FILE_NOT_PRESENT;
        return;
    }
    send_success_message_to_client(client);
    unlink(client->buffer);
    vector_erase(available_files, pos);
    client->connection_state = FINISHED;
}

void list_request(client_info* client) {
    size_t buffer_size = 128;
    char* file_list = malloc(buffer_size);
    size_t total_size = 0;
    VECTOR_FOR_EACH(available_files, file, const size_t len = strlen(file); 
        if (total_size + len + 1 >= buffer_size) { buffer_size *= 2; file_list = realloc(file_list, buffer_size); }
        memcpy(file_list + total_size, file, len); total_size += len; file_list[total_size++] = '\n'; );
    --total_size;
    send_success_message_to_client(client);
    if (write_client(client, &total_size, sizeof(total_size)) != sizeof(total_size)) {
        client->connection_state = DATA_SIZE_MISMATCH;
        return;
    }
    if (write_client(client, file_list, (ssize_t)total_size) != (ssize_t)total_size) {
        client->connection_state = DATA_SIZE_MISMATCH;
        return;
    }
    free(file_list);
    client->connection_state = FINISHED;
}

void terminate_connection(const client_info* client) {
    shutdown(client->socket_fd, SHUT_RDWR);
}

void send_error_message_to_client(const client_info* client) {
    write_client(client, "ERROR\n", 6);
}

void send_invalid_request_message(const client_info* client) {
    write_client(client, err_bad_request, 12);
}

void send_file_not_found_message(const client_info* client) {
    write_client(client, err_no_such_file, 13);
}

void send_data_mismatch_message(const client_info* client) {
    write_client(client, err_bad_file_size, 14);
}

void send_success_message_to_client(const client_info* client) {
    write_client(client, "OK\n", 3);
}

void* copy_client_info(void* data) {
    client_info* new_data = malloc(sizeof(client_info));
    memcpy(new_data, data, sizeof(client_info));
    return new_data;
}
