#pragma once
#include "Epoll.hpp"
#include "IoUring.hpp"
#include "Coroutine.hpp"
#include "Buffer.hpp"
#include <coroutine>
#include <span>
#include <unistd.h>

class Reactor; // forward decl

class Connect {
public:
    Connect(Epoll* epoll, IoUring* uring, Channel* channel, Reactor* reactor)
    : _epoll(epoll), _uring(uring), _channel(channel), _reactor(reactor),
      _fd(channel->get_fd()), _closed(false) {}

    ~Connect() {
        if (!_closed) close_fd();
    }

    void start() { _task = listen(); }

    Task listen() {
        for(;;) {
            co_await ConnAwaitable{ _epoll, _channel };
            if (_closed) break;
            _channel->handle_event();
            if (_closed) break;
        }
    }

    Channel* get_channel() { return _channel; }
    IoUring* get_uring() { return _uring; }
    int get_fd() const { return _fd; }

    void on_read() {
        if (_closed) return;
        char tmp[4096];
        ssize_t n = ::read(_fd, tmp, sizeof(tmp));
        if (n <= 0) { cleanup(); return; }
        _read_buf.input(std::span{tmp, static_cast<size_t>(n)});
        on_write();
    }

    void on_write() {
        if (_closed) return;
        if (_read_buf.size() > 0) {
            _write_buf.input(_read_buf.peek(_read_buf.size()));
            _read_buf.output(_read_buf.size());
            _uring->send(_fd, _write_buf);
        }
    }

    void on_close() {
        cleanup();
    }

    void on_error() {
        cleanup();
    }

    void close_fd() {
        if (_closed) return;
        _closed = true;
        _epoll->del(_channel);
        ::close(_fd);
    }

private:
    void cleanup() {
        if (_closed) return;
        close_fd();
    }

    Epoll*   _epoll;
    IoUring* _uring;
    Channel* _channel;
    Reactor* _reactor;
    int      _fd;
    bool     _closed;
    Task     _task;
    Buffer   _read_buf;
    Buffer   _write_buf;
};