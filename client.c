/**
 * nonstop_networking
 * CS 341 - Spring 2025
 */
#include "format.h"
#include <ctype.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <sys/stat.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <netdb.h>
#include <errno.h>
#include <fcntl.h>

#include "common.h"
ssize_t write_all_to_socket(int socket, const char *buffer, size_t count);
char **parse_args(int argc, char **argv);
verb check_args(char **args);
int main(int argc, char **argv) {
    LOG("PARSING AND CHECKING ARGS\n");
    char **args = parse_args(argc, argv);
    verb command = check_args(args);
    LOG("ARGS PARSED AND CHECKED\n");

    LOG("ESTABLISHING CONNECTION\n");
    char *host = args[0];
    char *port = args[1];
    char *remote_filename = args[3];
    char *local_filename = args[4];
    (void)remote_filename;

    struct stat local_stat;
    if (command == PUT && (stat(local_filename, &local_stat) != 0 || !S_ISREG(local_stat.st_mode))) {
        print_client_help();
        free(args);
        exit(EXIT_FAILURE);
    }

    struct addrinfo hints, *res, *p;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;

    int result = getaddrinfo(host, port, &hints, &res);
    if (result) {
        LOG("getaddrinfo: %s\n", gai_strerror(result));
        print_client_help();
        free(args);
        exit(EXIT_FAILURE);
    }

    //connect
    int sockfd;
    for(p = res; p != NULL; p = res->ai_next) {
        sockfd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (sockfd == -1) {
            LOG("socket\n");
            continue;
        }
        if (connect(sockfd, p->ai_addr, p->ai_addrlen) == -1) {
            LOG("connect\n");
            continue;
        }
        break;
    }

    if (p == NULL) {
        freeaddrinfo(res);
        LOG("Failed to connect to host %s at port %s\n", host, port);
        print_client_help();
        free(args);
        exit(EXIT_FAILURE);
    }
    freeaddrinfo(res);
    LOG("CONNECTION ESTABLISHED\n");

    //send request (and data)
    char hdr[1024];
    int hdrlen = 0;
    const char *verbstr = NULL;
    switch ((int)command) {
        case GET:
            verbstr = "GET";
            hdrlen = snprintf(hdr, sizeof(hdr), "%s %s\n", verbstr, remote_filename);
            break;
        case PUT:
            verbstr = "PUT";
            hdrlen = snprintf(hdr, sizeof(hdr), "%s %s\n", verbstr, remote_filename);
            break;
        case DELETE:
            verbstr = "DELETE";
            hdrlen = snprintf(hdr, sizeof(hdr), "%s %s\n", verbstr, remote_filename);
            break;
        case LIST:
            verbstr = "LIST";
            hdrlen = snprintf(hdr, sizeof(hdr), "%s\n", verbstr);
            break;
    }
    ssize_t rv = write_all_to_socket(sockfd, hdr, hdrlen);
    if (rv == (ssize_t)-1) {
        LOG("write\n");
        print_connection_closed();
        free(args);
        exit(EXIT_FAILURE);
    }

    if (command == PUT) {
        size_t file_size = local_stat.st_size;
        rv = write_all_to_socket(sockfd, (const char *)&file_size, sizeof(file_size));
        if (rv == (ssize_t)-1) {
            LOG("write\n");
            print_connection_closed();
            free(args);
            exit(EXIT_FAILURE);
        }

        int local_fd = open(local_filename, O_RDONLY);
        if (local_fd < 0) {
            LOG("open\n");
            print_client_help();
            free(args);
            exit(EXIT_FAILURE);
        }

        char file_buffer[8192];
        ssize_t r;
        while((r = read(local_fd, file_buffer, sizeof(file_buffer))) > 0) {
            rv = write_all_to_socket(sockfd, file_buffer, r);
            if (rv == (ssize_t)-1) {
                LOG("write\n");
                print_connection_closed();
                free(args);
                exit(EXIT_FAILURE);
            }
        }
        if (r < 0) {
            LOG("read\n");
            free(args);
            exit(EXIT_FAILURE);
        }
        close(local_fd);
    }

    shutdown(sockfd, SHUT_WR);

    //response
    char status[6];
    int si = 0;
    char c;

    while (read(sockfd, &c, 1) == 1 && c != '\n' && si < (int)sizeof(status)-1) {
        status[si++] = c;
    }
    status[si] = '\0';

    if (strcmp(status, "ERROR") == 0) {
        char msg[1024];
        int mi = 0;
        while (read(sockfd, &c, 1) == 1 && c != '\n' && mi < (int)sizeof(msg)-1) {
            msg[mi++] = c;
        }
        msg[mi] = '\0';

        print_error_message(msg);
        free(args);
        exit(EXIT_FAILURE);
    } else if (strcmp(status, "OK") != 0) {
        print_invalid_response();
        free(args);
        exit(EXIT_FAILURE);
    }

    if (command == GET || command == LIST) {
        size_t data_len;
        size_t off = 0;
        while (off < sizeof(data_len)) {
            ssize_t r = read(sockfd, ((char*)&data_len) + off, sizeof(data_len) - off);
            if (r <= 0) {
                LOG("read size\n");
                print_connection_closed();
                free(args);
                exit(EXIT_FAILURE);
            }
            off += r;
        }

        size_t remaining = data_len;
        char buf[8192];
        int outfd = (command == GET) ? open(local_filename, O_CREAT|O_WRONLY|O_TRUNC, 0777) : STDOUT_FILENO;

        if (outfd < 0) {
            LOG("output open\n");
            free(args);
            exit(EXIT_FAILURE);
        }

        while (remaining > 0) {
            ssize_t toread = remaining < sizeof(buf) ? remaining : sizeof(buf);
            ssize_t got;
            do {
                got = read(sockfd, buf, toread);
            } while (got < 0 && errno == EINTR);
            if (got < 0) {
                print_connection_closed();
                free(args);
                exit(EXIT_FAILURE);
            }
            if (got == 0)
                break;

            size_t written = 0;
            while (written < (size_t)got) {
                ssize_t w = write(outfd, buf + written, got - written);
                if (w < 0 && errno == EINTR) continue;
                if (w < 0) {
                    LOG("write output\n");
                    free(args);
                    exit(EXIT_FAILURE);
                }
                written += w;
            }
            remaining -= got;
        }

        if (remaining > 0) {
            print_too_little_data();
            if (command == GET)
                close(outfd);
            close(sockfd);
            free(args);
            exit(EXIT_FAILURE);
        }

        char ch;
        if (read(sockfd, &ch, 1) == 1) {
            print_received_too_much_data();
            if (command == GET)
                close(outfd);
            close(sockfd);
            free(args);
            exit(EXIT_FAILURE);
        }

        if (command == GET)
            close(outfd);

    } else {
        /* PUT or DELETE succeeded */
        print_success();
    }

    free(args);
    close(sockfd);
    return 0;
}

/**
 * Given commandline argc and argv, parses argv.
 *
 * argc argc from main()
 * argv argv from main()
 *
 * Returns char* array in form of {host, port, method, remote, local, NULL}
 * where `method` is ALL CAPS
 */
char **parse_args(int argc, char **argv) {
    if (argc < 3) {
        return NULL;
    }

    char *host = strtok(argv[1], ":");
    char *port = strtok(NULL, ":");
    if (port == NULL) {
        return NULL;
    }

    char **args = calloc(1, 6 * sizeof(char *));
    args[0] = host;
    args[1] = port;
    args[2] = argv[2];
    char *temp = args[2];
    while (*temp) {
        *temp = toupper((unsigned char)*temp);
        temp++;
    }
    if (argc > 3) {
        args[3] = argv[3];
    }
    if (argc > 4) {
        args[4] = argv[4];
    }

    return args;
}

/**
 * Validates args to program.  If `args` are not valid, help information for the
 * program is printed.
 *
 * args     arguments to parse
 *
 * Returns a verb which corresponds to the request method
 */
verb check_args(char **args) {
    if (args == NULL) {
        print_client_usage();
        exit(1);
    }

    char *command = args[2];

    if (strcmp(command, "LIST") == 0) {
        return LIST;
    }

    if (strcmp(command, "GET") == 0) {
        if (args[3] != NULL && args[4] != NULL) {
            return GET;
        }
        print_client_help();
        exit(1);
    }

    if (strcmp(command, "DELETE") == 0) {
        if (args[3] != NULL) {
            return DELETE;
        }
        print_client_help();
        exit(1);
    }

    if (strcmp(command, "PUT") == 0) {
        if (args[3] == NULL || args[4] == NULL) {
            print_client_help();
            exit(1);
        }
        return PUT;
    }

    // Not a valid Method
    print_client_help();
    exit(1);
}

ssize_t write_all_to_socket(int socket, const char *buffer, size_t count) {
    size_t total_written = 0;
    while (total_written < count) {
        ssize_t bytes_written = write(socket, buffer + total_written, count - total_written);
        if (bytes_written <= 0) {
            if (bytes_written < 0 && errno == EINTR)
                continue;  
            return -1;
        }
        total_written += bytes_written;
    }
    return total_written;
}
