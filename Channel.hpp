#pragma once
#include <unordered_map>
#include <functional>
#include <sys/epoll.h>

enum class Event : uint32_t {   Read = EPOLLIN, Write = EPOLLOUT,
                                Error = EPOLLERR, Close = EPOLLHUP,
                                None = 0 };

class Channel {
public:
    using EventCallback = std::function<void()>;

    Channel(int fd) : _fd(fd) {}

    void set_event(Event event) { _event = event; }
    void set_event_callback(Event event, EventCallback cb) { _callbacks[event] = std::move(cb); }
    int get_fd() const { return _fd; }
    Event get_event() const { return _event; }
    void set_coro(void* coro) { _coro = coro; }
    void* get_coro() const { return _coro; }
    void set_data(void* data) { _data = data; }
    void* get_data() const { return _data; }

    void handle_event() {
        uint32_t ev = static_cast<uint32_t>(_event);
        if (ev & static_cast<uint32_t>(Event::Close)) {
            auto it = _callbacks.find(Event::Close);
            if (it != _callbacks.end() && it->second) it->second();
        }
        if (ev & static_cast<uint32_t>(Event::Error)) {
            auto it = _callbacks.find(Event::Error);
            if (it != _callbacks.end() && it->second) it->second();
        }
        if (ev & static_cast<uint32_t>(Event::Read)) {
            auto it = _callbacks.find(Event::Read);
            if (it != _callbacks.end() && it->second) it->second();
        }
        if (ev & static_cast<uint32_t>(Event::Write)) {
            auto it = _callbacks.find(Event::Write);
            if (it != _callbacks.end() && it->second) it->second();
        }
    }

private:
    int _fd = -1;
    Event _event = Event::None; // 当前触发了什么事件
    void* _coro = nullptr;      // 协程句柄地址
    void* _data = nullptr;      // 通用数据指针
    std::unordered_map<Event, EventCallback> _callbacks;
};