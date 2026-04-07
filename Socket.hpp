#pragma once
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <stdexcept>

class Socket {
public:
    Socket() = delete;
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    Socket(Socket&&) = delete;
    Socket& operator=(Socket&&) = delete;

    ~Socket() {
        close(_fd);
    }
    
    Socket(int port) : _port(port) {
        _fd = socket(AF_INET, SOCK_STREAM, 0);
        if(-1 == _fd) {
            throw std::runtime_error("socket error");
        }
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = INADDR_ANY;
        address.sin_port = htons(_port);
        int opt = 1;
        if(-1 == setsockopt(_fd, SOL_SOCKET, SO_REUSEADDR, (const void *)&opt, sizeof(opt))) {
            throw std::runtime_error("setsockopt error");
        }
        if(-1 == setsockopt(_fd, SOL_SOCKET, SO_REUSEPORT, (const void *)&opt, sizeof(opt))) {
            // SO_REUSEPORT not critical, ignore if unsupported
        }
        if (-1 == bind(_fd, (struct sockaddr *)&address, sizeof(address))) {
            throw std::runtime_error("bind error");
        }
        if (-1 == listen(_fd, 65535)) {
            throw std::runtime_error("listen error");
        }
    }

    int get_conn() {
        return accept(_fd, nullptr, nullptr);
    }

    int get_fd() const {
        return _fd;
    }

    int get_port() const {
        return _port;
    }
    
private:
    int _fd;
    int _port;
    struct sockaddr_in address;
};