#pragma once

#include <sys/socket.h>
#include <sys/uio.h>

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

#include "ipc.h"
#include "util.h"

namespace maru {

/// Serialize an AllocResp + device path + device UUID into a single payload buffer.
inline std::vector<uint8_t> serializeAllocResp(const AllocResp &resp,
                                                const std::string &path,
                                                const std::string &deviceUuid = "") {
    uint32_t pathLen = path.size();
    uint16_t uuidLen = deviceUuid.size();
    size_t totalSize = sizeof(resp) + sizeof(pathLen) + pathLen
                       + sizeof(uuidLen) + uuidLen;
    std::vector<uint8_t> buf(totalSize);

    size_t off = 0;
    std::memcpy(buf.data() + off, &resp, sizeof(resp));
    off += sizeof(resp);
    std::memcpy(buf.data() + off, &pathLen, sizeof(pathLen));
    off += sizeof(pathLen);
    if (pathLen > 0) {
        std::memcpy(buf.data() + off, path.data(), pathLen);
        off += pathLen;
    }
    std::memcpy(buf.data() + off, &uuidLen, sizeof(uuidLen));
    off += sizeof(uuidLen);
    if (uuidLen > 0) {
        std::memcpy(buf.data() + off, deviceUuid.data(), uuidLen);
    }
    return buf;
}

/// Serialize a GetAccessResp + path + offset/length + UUID into a single payload buffer.
inline std::vector<uint8_t> serializeGetAccessResp(
    int32_t status, const std::string &path,
    uint64_t offset, uint64_t length,
    const std::string &deviceUuid = "") {
    uint32_t pathLen = path.size();
    uint16_t uuidLen = deviceUuid.size();
    GetAccessResp resp{};
    resp.status = status;
    resp.pathLen = pathLen;

    size_t totalSize = sizeof(resp) + pathLen + sizeof(offset) + sizeof(length)
                       + sizeof(uuidLen) + uuidLen;
    std::vector<uint8_t> buf(totalSize);

    size_t off = 0;
    std::memcpy(buf.data() + off, &resp, sizeof(resp));
    off += sizeof(resp);
    if (pathLen > 0) {
        std::memcpy(buf.data() + off, path.data(), pathLen);
        off += pathLen;
    }
    std::memcpy(buf.data() + off, &offset, sizeof(offset));
    off += sizeof(offset);
    std::memcpy(buf.data() + off, &length, sizeof(length));
    off += sizeof(length);
    std::memcpy(buf.data() + off, &uuidLen, sizeof(uuidLen));
    off += sizeof(uuidLen);
    if (uuidLen > 0) {
        std::memcpy(buf.data() + off, deviceUuid.data(), uuidLen);
    }
    return buf;
}

/// Send an error response. Returns 0 on success, -errno on write failure.
inline int sendError(int fd, int32_t status, const std::string &msg) {
    ErrorResp er{};
    er.status = status;
    er.msgLen = msg.size();

    MsgHeader hdr{};
    hdr.magic = kMagic;
    hdr.version = kVersion;
    hdr.type = static_cast<uint16_t>(MsgType::ERROR_RESP);
    hdr.payloadLen = sizeof(ErrorResp) + er.msgLen;

    int rc = writeFull(fd, &hdr, sizeof(hdr));
    if (rc != 0) return rc;
    rc = writeFull(fd, &er, sizeof(er));
    if (rc != 0) return rc;
    if (er.msgLen > 0) {
        rc = writeFull(fd, msg.data(), er.msgLen);
        if (rc != 0) return rc;
    }
    return 0;
}

/// Send a response with header + payload. Returns 0 on success, -errno on write failure.
inline int sendResp(int fd, MsgType type, const void *payload,
                    size_t payloadSize) {
    MsgHeader rh{};
    rh.magic = kMagic;
    rh.version = kVersion;
    rh.type = static_cast<uint16_t>(type);
    rh.payloadLen = payloadSize;
    int rc = writeFull(fd, &rh, sizeof(rh));
    if (rc != 0) return rc;
    if (payloadSize > 0) {
        rc = writeFull(fd, payload, payloadSize);
        if (rc != 0) return rc;
    }
    return 0;
}

/// sendResp over a Unix socket with `passFd` attached (SCM_RIGHTS) to the
/// first bytes. The caller keeps its own copy of `passFd`.
inline int sendRespWithFd(int fd, MsgType type, const void *payload, size_t payloadSize,
                          int passFd) {
    MsgHeader rh{};
    rh.magic = kMagic;
    rh.version = kVersion;
    rh.type = static_cast<uint16_t>(type);
    rh.payloadLen = payloadSize;
    std::vector<uint8_t> buf(sizeof(rh) + payloadSize);
    std::memcpy(buf.data(), &rh, sizeof(rh));
    if (payloadSize > 0) std::memcpy(buf.data() + sizeof(rh), payload, payloadSize);

    iovec iov{buf.data(), buf.size()};
    alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int))]{};
    msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control;
    msg.msg_controllen = sizeof(control);
    cmsghdr *cmsg = CMSG_FIRSTHDR(&msg);
    cmsg->cmsg_level = SOL_SOCKET;
    cmsg->cmsg_type = SCM_RIGHTS;
    cmsg->cmsg_len = CMSG_LEN(sizeof(int));
    std::memcpy(CMSG_DATA(cmsg), &passFd, sizeof(int));

    ssize_t sent = 0;
    do {
        sent = ::sendmsg(fd, &msg, MSG_NOSIGNAL);
    } while (sent < 0 && errno == EINTR);
    if (sent < 0) return -errno;
    if (sent == 0) return -EPIPE;
    const size_t done = static_cast<size_t>(sent);
    return done < buf.size() ? writeFull(fd, buf.data() + done, buf.size() - done) : 0;
}

}  // namespace maru
