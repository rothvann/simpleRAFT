#pragma once

#include <grpcpp/grpcpp.h>

#include <array>
#include <memory>
#include <mutex>
#include <queue>

namespace server_utils {

enum class Operation {
  CONNECT = 0,
  READ = 1,
  WRITE = 2,
  FINISH = 3,
};

using HandlerId = uintptr_t;

class RequestHandlerBase;

struct HandlerTag {
  HandlerId id;
  Operation op;
};

inline std::array<std::unique_ptr<HandlerTag>, 4> makeTags(HandlerId id) {
  std::array<std::unique_ptr<HandlerTag>, 4> tags;
  for (int i = 0; i < 4; ++i) {
    tags[static_cast<size_t>(i)] =
        std::make_unique<HandlerTag>(HandlerTag{id, static_cast<Operation>(i)});
  }
  return tags;
}

class RequestHandlerBase {
 public:
  virtual void dispatch(Operation op, bool ok) = 0;
  virtual bool stopped() const = 0;
  virtual ~RequestHandlerBase() = default;
};

template <typename W, typename R, typename S, typename Ctx>
class RequestHandler : public RequestHandlerBase {
 public:
  explicit RequestHandler(HandlerId id,
                          std::unique_ptr<Ctx> ctx,
                          std::unique_ptr<S> stream,
                          std::array<std::unique_ptr<HandlerTag>, 4> tags);

  void* getConnectTag() { return getOpTag(Operation::CONNECT); }
  void* getOpTag(Operation op) const;

  HandlerId id() const { return id_; }

  bool stopped() const override { return stopped_; }

  void write(W msg);
  virtual void handleConnect(bool ok) {}
  virtual void handleRead(bool ok) = 0;
  virtual void handleWrite(bool ok) = 0;
  virtual void handleFinish(bool ok) = 0;

  Ctx* context() { return ctx_.get(); }
  void dispatch(Operation op, bool ok) override;

 protected:
  R& getMessage();
  void readNext();

  std::unique_ptr<Ctx> ctx_;
  std::unique_ptr<S> stream_;

 private:
  HandlerId id_;
  std::array<std::unique_ptr<HandlerTag>, 4> handlerTags_;
  std::mutex writeLock_;
  std::queue<W> msgQueue_;
  bool writing_ = false;
  bool connected_ = false;
  bool stopped_ = false;
  R message_;
};

// -----------------------------------------------------------------------------
// Implementation
// -----------------------------------------------------------------------------

template <typename W, typename R, typename S, typename Ctx>
RequestHandler<W, R, S, Ctx>::RequestHandler(
    HandlerId id,
    std::unique_ptr<Ctx> ctx,
    std::unique_ptr<S> stream,
    std::array<std::unique_ptr<HandlerTag>, 4> tags)
    : ctx_(std::move(ctx)),
      stream_(std::move(stream)),
      id_(id),
      handlerTags_(std::move(tags)) {}

template <typename W, typename R, typename S, typename Ctx>
void* RequestHandler<W, R, S, Ctx>::getOpTag(Operation op) const {
  return handlerTags_[static_cast<size_t>(op)].get();
}

template <typename W, typename R, typename S, typename Ctx>
void RequestHandler<W, R, S, Ctx>::dispatch(Operation op, bool ok) {
  switch (op) {
    case Operation::CONNECT:
      connected_ = ok;
      if (!ok) stopped_ = true;
      handleConnect(ok);
      if (ok) {
        {
          std::lock_guard<std::mutex> lock(writeLock_);
          if (!msgQueue_.empty() && !writing_) {
            writing_ = true;
            stream_->Write(msgQueue_.front(), getOpTag(Operation::WRITE));
          }
        }
        stream_->Read(&message_, getOpTag(Operation::READ));
      }
      break;
    case Operation::READ:
      handleRead(ok);
      stream_->Read(&message_, getOpTag(Operation::READ));
      break;
    case Operation::WRITE: {
      handleWrite(ok);
      {
        std::lock_guard<std::mutex> lock(writeLock_);
        if (ok) {
          msgQueue_.pop();
          if (!msgQueue_.empty()) {
            stream_->Write(msgQueue_.front(), getOpTag(Operation::WRITE));
            return;
          }
        } else {
          while (!msgQueue_.empty()) {
            msgQueue_.pop();
          }
          connected_ = false;
        }
        writing_ = false;
      }
      break;
    }
    case Operation::FINISH:
      stopped_ = true;
      handleFinish(ok);
      break;
  }
}

template <typename W, typename R, typename S, typename Ctx>
R& RequestHandler<W, R, S, Ctx>::getMessage() {
  return message_;
}

template <typename W, typename R, typename S, typename Ctx>
void RequestHandler<W, R, S, Ctx>::write(W msg) {
  std::lock_guard<std::mutex> lock(writeLock_);
  msgQueue_.push(std::move(msg));
  if (connected_ && !writing_) {
    writing_ = true;
    stream_->Write(msgQueue_.front(), getOpTag(Operation::WRITE));
  }
}

template <typename W, typename R, typename S, typename Ctx>
void RequestHandler<W, R, S, Ctx>::readNext() {
  stream_->Read(&message_, getOpTag(Operation::READ));
}

}  // namespace server_utils
