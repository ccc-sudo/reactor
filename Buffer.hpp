#pragma once
#include <vector>
#include <string>
#include <span>

class Buffer {
public:
    Buffer() : _buf(), _ri(0) {}
    // 获取可读数据大小
    size_t size() const {
        return _buf.size() - _ri;
    }
    // 从缓冲区拿数据（消费）
    std::string output(size_t len) {
        if(len > size()) len = size();
        std::string result(_buf.begin() + _ri, _buf.begin() + _ri + len);
        _ri += len;
        if(_ri == _buf.size()) {
            _buf.resize(0); // 这里并不会改变实际空间大小
            _ri = 0;
        }
        return std::move(result);
    }
    // 查看缓冲区数据（不消费）
    std::span<const char> peek(size_t len) const {
        if(len > size()) len = size();
        return std::span<const char>{_buf.data() + _ri, len};
    }
    // 把数据写到缓冲区
    void input(std::span<const char> data) {
        _buf.insert(_buf.end(), data.begin(), data.end());
    }
private:
    std::vector<char> _buf;
    size_t _ri;
};