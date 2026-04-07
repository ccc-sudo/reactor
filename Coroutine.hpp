#pragma once
#include <coroutine>
#include "Epoll.hpp"
#include "Channel.hpp"

// 这个文件封装协程基础设施



struct Task {

    struct promise_type {
    public:
        Task get_return_object() {
            return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_never initial_suspend() noexcept { return {}; }
        std::suspend_never final_suspend() noexcept { return {}; }
        void return_void() {}
        void unhandled_exception() {}
    };

    Task() : coro(nullptr) {}
    Task(std::coroutine_handle<promise_type> h) : coro(h) {}

    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    Task(Task&& other) noexcept : coro(other.coro) { other.coro = nullptr; }

    Task& operator=(Task&& other) noexcept {
        if (this != &other) {
            if (coro) coro.destroy();
            coro = other.coro;
            other.coro = nullptr;
        }
        return *this;
    }

    ~Task() { if (coro) coro.destroy(); }

    std::coroutine_handle<promise_type> coro;
};


struct AcceptAwaitable {
    
    Epoll* epoll;
    Channel* channel;

    bool await_ready() const noexcept { return false; }

    void await_suspend(std::coroutine_handle<> h) const noexcept {
        channel->set_event(Event::Read);
        channel->set_coro(h.address());
        epoll->add(channel);
    }

    void await_resume() const noexcept {
        epoll->del(channel);
    }
};


struct ConnAwaitable {

    Epoll* epoll;
    Channel* channel;

    bool await_ready() const noexcept { return false; }

    void await_suspend(std::coroutine_handle<> h) const noexcept {
        channel->set_event(Event::Read);
        channel->set_coro(h.address());
        epoll->add(channel);
    }

    void await_resume() const noexcept {
        epoll->del(channel);
    }
};
