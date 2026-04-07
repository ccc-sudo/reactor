#pragma once
#include <thread>
#include "Accept.hpp"
#include "Connect.hpp"
#include "EventLoop.hpp"

class ThreadLoop {
public:
    ThreadLoop(EventLoop* eventLoop)
    : _eventLoop(eventLoop){}

    virtual void run() {}

    EventLoop* _eventLoop;
    std::thread _thread;
};

class AcceptThreadLoop : public ThreadLoop {
public:
    AcceptThreadLoop(EventLoop* eventLoop, Accept* accept)
    : ThreadLoop(eventLoop), _accept(accept) {}

    void run() {
        _thread = std::thread([this]() {
            auto task = _accept->accept();
            _eventLoop->loop();
        });
    }
    
    Accept* _accept;
};

class ConnectThreadLoop : public ThreadLoop {
public:
    ConnectThreadLoop(EventLoop* eventLoop, Connect* connect)
    : ThreadLoop(eventLoop), _connect(connect) {}
    
    void run() {
        _thread = std::thread([this]() {
            _eventLoop->loop();
        });
    }
    
    Connect* _connect;
};