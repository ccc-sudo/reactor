#pragma once
#include <coroutine>
#include <unistd.h>
#include <cerrno>
#include "Channel.hpp"

enum class EpollOp:int { Add = EPOLL_CTL_ADD, Mod = EPOLL_CTL_MOD, Del = EPOLL_CTL_DEL };


class Epoll {
public:
    Epoll() {
        _fd = epoll_create(1);
        if (_fd == -1) throw std::runtime_error("epoll_create failed");
    }

    ~Epoll() { close(_fd); }

    void add(Channel* channel) {
        _channels[channel->get_fd()] = channel;
        update(EpollOp::Add, channel);
    }

    void mod(Channel* channel) {
        update(EpollOp::Mod, channel);
    }

    void del(Channel* channel) {
        _channels.erase(channel->get_fd());
        struct epoll_event ev{};
        epoll_ctl(_fd, EPOLL_CTL_DEL, channel->get_fd(), &ev);
    }

    std::vector<Channel*> wait(int timeout = -1) {
        int n = epoll_wait(_fd, _evs, 1024, timeout);
        if (n == -1) {
            if (errno == EINTR) return {};
            throw std::runtime_error("epoll_wait failed");
        }
        std::vector<Channel*> ans;
        for (int i = 0; i < n; ++i) {
            auto it = _channels.find(_evs[i].data.fd);
            if (it != _channels.end()) {
                it->second->set_event(static_cast<Event>(_evs[i].events));
                ans.push_back(it->second);
            }
        }
        return std::move(ans);
    }

private:
    void update(EpollOp op, Channel* channel) {
        struct epoll_event ev;
        ev.data.fd = channel->get_fd();
        ev.events = static_cast<uint32_t>(channel->get_event());
        if (epoll_ctl(_fd, static_cast<int>(op), channel->get_fd(), &ev) == -1) {
            throw std::runtime_error("epoll_ctl failed");
        }
    }
private:
    int _fd;
    struct epoll_event _evs[1024];
    std::unordered_map<int, Channel*> _channels;
};