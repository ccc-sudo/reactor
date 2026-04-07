#pragma once
#include <liburing.h>
#include <span>
#include <vector>
#include <stdexcept>
#include "Buffer.hpp"

class IoUring {
public:
    IoUring(uint32_t entries = 256) {
        if (io_uring_queue_init(entries, &_ring, 0) < 0)
            throw std::runtime_error("io_uring_queue_init failed");
    }
    ~IoUring() { io_uring_queue_exit(&_ring); }

    IoUring(const IoUring&) = delete;
    IoUring& operator=(const IoUring&) = delete;

    // TCP → Buffer
    void recv(int fd, Buffer& buf) {
        auto* r = new Req{.write = false, .buf = &buf};
        r->tmp.resize(4096);
        submit(fd, r);
    }

    // Buffer → TCP
    void send(int fd, Buffer& buf) {
        if (buf.size() == 0) return;
        submit(fd, new Req{.write = true, .buf = &buf});
    }

    // 返回 {处理完成数, 是否有挂起的重试请求}
    std::pair<int, bool> poll() {
        io_uring_cqe* cqe;
        unsigned head = 0, n = 0;
        bool pending = false;
        io_uring_for_each_cqe(&_ring, head, cqe) {
            ++n;
            auto* r = static_cast<Req*>(io_uring_cqe_get_data(cqe));
            if (r) {
                if (!r->write && cqe->res > 0)
                    r->buf->input(std::span{r->tmp.data(), static_cast<size_t>(cqe->res)});
                if (r->write && cqe->res > 0) {
                    r->buf->output(static_cast<size_t>(cqe->res));
                    if (r->buf->size() > 0) {
                        submit(r->fd, r);
                        pending = true;
                        continue;
                    }
                }
                delete r;
            }
        }
        io_uring_cq_advance(&_ring, n);
        return {n, pending};
    }

    void wait() { io_uring_wait_cqe(&_ring, nullptr); }

private:
    struct Req {
        bool               write;
        int                fd = -1;
        Buffer*            buf = nullptr;
        std::vector<char>  tmp;
    };

    void submit(int fd, Req* r) {
        r->fd = fd;
        auto* sqe = io_uring_get_sqe(&_ring);
        if (r->write) {
            auto data = r->buf->peek(r->buf->size());
            io_uring_prep_send(sqe, fd, data.data(), data.size(), 0);
        } else {
            io_uring_prep_recv(sqe, fd, r->tmp.data(), r->tmp.size(), 0);
        }
        io_uring_sqe_set_data(sqe, r);
        io_uring_submit(&_ring);
    }

    io_uring _ring;
};
