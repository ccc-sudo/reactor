#pragma once
#include "Socket.hpp"
#include "Accept.hpp"
#include "Channel.hpp"
#include "Epoll.hpp"
#include "EventLoop.hpp"
#include "ThreadLoop.hpp"
#include "Connect.hpp"
#include "IoUring.hpp"
#include "Buffer.hpp"
#include <thread>
#include <memory>
#include <mutex>
#include <unistd.h>

class Reactor {
public:
    Reactor(int port, int conn_thread_num = 4)
    :   _socket(port),
        _accept_channel(_socket.get_fd()),
        _accept(&_accept_epoll, &_accept_channel),
        _accept_loop(&_accept_epoll),
        _accept_thread(&_accept_loop, &_accept),
        _running(false) {
        _conn_thread_list.reserve(conn_thread_num);
        for (int i = 0; i < conn_thread_num; ++i) {
            auto epoll  = std::make_unique<Epoll>();
            auto uring  = std::make_unique<IoUring>();
            auto loop   = std::make_unique<EventLoop>(epoll.get(), uring.get());
            auto thread = std::make_unique<ConnectThreadLoop>(loop.get(), nullptr);
            _conn_thread_list.emplace_back(std::move(epoll), std::move(uring), std::move(loop), std::move(thread));
        }
    }

    ~Reactor() {
        stop();
    }

    void run() {
        // 启动连接处理线程 每个线程运行 EventLoop::loop
        for (auto& [epoll, uring, loop, thread] : _conn_thread_list) {
            thread->_thread = std::thread([this, loop = loop.get()]() {
                try { loop->loop(); } catch (...) {}
            });
        }
        // accept 回调：收到新连接后轮询分配给连接线程
        _accept_channel.set_event_callback(Event::Read, [this]() {
            int conn_fd = _socket.get_conn();
            if (conn_fd == -1) return;
            std::lock_guard<std::mutex> lock(_conn_mutex);
            size_t idx = _next_conn_idx % _conn_thread_list.size();
            _next_conn_idx += 1;
            auto& [epoll, uring, loop, thread] = _conn_thread_list[idx];
            auto channel = new Channel(conn_fd);
            auto conn = std::make_unique<Connect>(epoll.get(), uring.get(), channel, this);

            channel->set_event_callback(Event::Read, [conn = conn.get()]() {
                conn->on_read();
            });
            channel->set_event_callback(Event::Write, [conn = conn.get()]() {
                conn->on_write();
            });
            channel->set_event_callback(Event::Close, [conn = conn.get()]() {
                conn->on_close();
            });
            channel->set_event_callback(Event::Error, [conn = conn.get()]() {
                conn->on_error();
            });

            conn->start();
            _conns.emplace_back(std::move(conn), std::unique_ptr<Channel>(channel));
        });
        // 主线程运行 accept 协程
        _accept_thread.run();
        if (_accept_thread._thread.joinable()) {
            _accept_thread._thread.join();
        }
    }

    void remove_conn(Channel* channel) {
        std::lock_guard<std::mutex> lock(_conn_mutex);
        for (auto it = _conns.begin(); it != _conns.end(); ++it) {
            if (it->second.get() == channel) {
                _conns.erase(it);
                break;
            }
        }
    }

private:
    void stop() {
        _running = false;
    }

    size_t _next_conn_idx = 0;
    std::mutex _conn_mutex;
    bool _running;

    Socket _socket;

    Epoll _accept_epoll;
    Channel _accept_channel;
    Accept _accept;
    EventLoop _accept_loop;
    AcceptThreadLoop _accept_thread;

    std::vector<std::tuple<
        std::unique_ptr<Epoll>,
        std::unique_ptr<IoUring>,
        std::unique_ptr<EventLoop>,
        std::unique_ptr<ConnectThreadLoop>
    >> _conn_thread_list;

    std::vector<std::pair<
        std::unique_ptr<Connect>,
        std::unique_ptr<Channel>
    >> _conns;
};
