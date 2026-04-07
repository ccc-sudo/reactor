#pragma once
#include "Epoll.hpp"
#include "Coroutine.hpp"
#include <coroutine>

class Accept {
public:
    Accept(Epoll* epoll, Channel* channel)
    : _epoll(epoll), _channel(channel){}

    Task accept() {
        for(;;) {
            co_await AcceptAwaitable{ _epoll, _channel };
            _channel->handle_event();
        }
    }

private:
    Epoll* _epoll;
    Channel* _channel;
};