#pragma once
#include <vector>
#include <mutex>
#include "Epoll.hpp"
#include "IoUring.hpp"
#include <coroutine>

class EventLoop {
public:
    EventLoop(Epoll* epoll, IoUring* uring = nullptr) : _epoll(epoll), _uring(uring) {}

    Task loop() {
        for(;;) {
            bool uring_pending = false;
            if (_uring) {
                auto [n, pending] = _uring->poll();
                uring_pending = pending;
            }
            auto cs = _epoll->wait(uring_pending ? 0 : -1);
            for(auto& c: cs) std::coroutine_handle<>::from_address(c->get_coro()).resume();
        }
    }

private:
    Epoll* _epoll;
    IoUring* _uring;
};