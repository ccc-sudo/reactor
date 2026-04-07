#include "Reactor.hpp"
#include <iostream>
#include <csignal>

static Reactor* g_reactor = nullptr;

void signal_handler(int) {}

int main(int argc, char* argv[]) {
    int port = 8080;
    if (argc > 1) port = std::atoi(argv[1]);

    std::cout << "Reactor Echo Server listening on port " << port << std::endl;
    std::signal(SIGINT, signal_handler);

    Reactor reactor(port);
    reactor.run();
    return 0;
}
